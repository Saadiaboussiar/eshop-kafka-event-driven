import json
from datetime import datetime, timedelta, timezone
from confluent_kafka import Consumer, Producer, TopicPartition

from python.services.payment_service import process_payment

consumer_config = {
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "group.id": "E-Shop-retry-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}

retry_producer_config = {
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "client.id": "E-Shop-retry-producer",
    "acks": "all",
    "enable.idempotence": True
}

dlt_producer_config = {
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "client.id": "E-Shop-dlt-producer",
    "acks": "all",
    "enable.idempotence": True
}

delay_seconds = {1: 5, 2: 15, 3: 30}
MAX_ATTEMPT = 3

delivery_result = {"delivered": False, "error": None}


def delivery_report(error, message):
    if error is not None:
        delivery_result["error"] = str(error)
        print(f"Erreur de livraison : {error}")
    else:
        delivery_result["delivered"] = True
        print(
            f"Message publié dans {message.topic()} "
            f"partition={message.partition()} "
            f"offset={message.offset()}"
        )


consumer = Consumer(consumer_config)
retry_producer = Producer(retry_producer_config)
dlt_producer = Producer(dlt_producer_config)
consumer.subscribe(["orders-retry"])

# Partitions suspendues : (topic, partition) -> date de reprise
resume_at = {}


def publish_and_confirm(producer, topic, key, value):
    """Publie et renvoie True seulement si la livraison est confirmée."""
    delivery_result["delivered"] = False
    delivery_result["error"] = None
    try:
        producer.produce(topic=topic, key=key, value=value, on_delivery=delivery_report)
    except BufferError as e:
        print(f"File du producteur saturée : {e}")
        return False
    except Exception as e:
        print(f"Erreur lors de la publication dans {topic} : {e}")
        return False
    remaining = producer.flush(10)
    return remaining == 0 and delivery_result["delivered"]


def commit(msg):
    try:
        consumer.commit(message=msg, asynchronous=False)
        print("Offset validé pour le message RETRY.")
        return True
    except Exception as e:
        print(f"Erreur lors du commit (RETRY) : {e}")
        return False


def send_to_dlt(msg, data, error_text, attempt=None):
    """Publie dans orders-dlt, attend la confirmation, puis commit."""
    if data is not None:
        o_topic = data.get("original_topic")
        o_partition = data.get("original_partition")
        o_offset = data.get("original_offset")
        o_key = data.get("original_key")
        o_value = json.dumps(data.get("order"), ensure_ascii=False)
    else:
        # Enveloppe illisible : on garde la référence du message Retry lui-même
        o_topic, o_partition, o_offset = msg.topic(), msg.partition(), msg.offset()
        o_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
        o_value = msg.value().decode("utf-8", errors="replace") if msg.value() else None

    dlt_message = {
        "original_topic": o_topic,
        "original_partition": o_partition,
        "original_offset": o_offset,
        "original_key": o_key,
        "error": error_text,
        "original_value": o_value,
        "attempt": attempt
    }
    dlt_key = f"{o_topic}:{o_partition}:{o_offset}"

    if publish_and_confirm(dlt_producer, "orders-dlt", dlt_key,
                           json.dumps(dlt_message, ensure_ascii=False)):
        print("Confirmation de publication DLT reçue.")
        return commit(msg)
    print("Échec de la publication dans la DLT. Offset non validé.")
    return False


def parse_envelope(raw_value):
    """Renvoie (enveloppe, date d'échéance) ou lève ValueError."""
    if raw_value is None:
        raise ValueError("Message sans contenu")
    try:
        data = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ValueError(f"Erreur de format : {e}")
    if not isinstance(data, dict):
        raise ValueError("L'enveloppe Retry doit être un objet JSON")
    if not isinstance(data.get("order"), dict):
        raise ValueError("Champ 'order' manquant ou invalide")
    attempt = data.get("attempt")
    if isinstance(attempt, bool) or not isinstance(attempt, int) \
            or not 1 <= attempt <= MAX_ATTEMPT:
        raise ValueError("Champ 'attempt' invalide")
    try:
        due = datetime.fromisoformat(data["next_retry_at"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("Champ 'next_retry_at' manquant ou invalide")
    if due.tzinfo is None:
        due = due.replace(tzinfo=timezone.utc)
    return data, due


try:
    while True:

        # 1. Reprendre les partitions dont l'attente est terminée
        now = datetime.now(timezone.utc)
        for tp_key, when in list(resume_at.items()):
            if now >= when:
                try:
                    consumer.resume([TopicPartition(tp_key[0], tp_key[1])])
                    print(f"Partition {tp_key[1]} reprise.")
                except Exception as e:
                    print(f"Reprise impossible (rebalance ?) : {e}")
                del resume_at[tp_key]

        # 2. Lire un message
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Erreur : {msg.error()}")
            continue

        # 3. Valider l'enveloppe ; sinon -> DLT
        try:
            data, due = parse_envelope(msg.value())
        except ValueError as e:
            print(f"Enveloppe Retry invalide : {e}")
            if not send_to_dlt(msg, None, str(e)):
                break
            continue

        order = data["order"]
        attempt = data["attempt"]

        # 4. Date pas encore atteinte : suspendre la partition et revenir sur ce message
        if datetime.now(timezone.utc) < due:
            tp = TopicPartition(msg.topic(), msg.partition(), msg.offset())
            consumer.pause([tp])
            consumer.seek(tp)
            resume_at[(msg.topic(), msg.partition())] = due
            print(
                f"Commande {order.get('order_id')} (attempt={attempt}) attend jusqu'à "
                f"{due.isoformat()} : partition {msg.partition()} suspendue"
            )
            continue

        # 5. Tentative de paiement
        payment_ok = False
        last_error = None
        try:
            process_payment(order, attempt=attempt)
            payment_ok = True
        except ConnectionError as e:
            last_error = str(e)
            print(f"Échec temporaire (attempt={attempt}) : {last_error}")

        if payment_ok:
            if not commit(msg):
                break
            continue

        # 6. Échec : nouvelle tentative ou DLT
        next_attempt = attempt + 1

        if next_attempt <= MAX_ATTEMPT:
            next_retry_at = (
                datetime.now(timezone.utc) + timedelta(seconds=delay_seconds[next_attempt])
            ).isoformat()

            new_envelope = {
                "order": order,
                "attempt": next_attempt,
                "next_retry_at": next_retry_at,
                "original_topic": data.get("original_topic"),
                "original_partition": data.get("original_partition"),
                "original_offset": data.get("original_offset"),
                "original_key": data.get("original_key")
            }

            if publish_and_confirm(retry_producer, "orders-retry",
                                   data.get("original_key"),
                                   json.dumps(new_envelope, ensure_ascii=False)):
                print(f"Tentative {next_attempt} programmée pour {next_retry_at}")
                if not commit(msg):
                    break
            else:
                print("Échec de la publication Retry. Offset non validé.")
                break
        else:
            # attempt=3 a échoué : pas de 4e tentative
            if not send_to_dlt(
                msg, data,
                f"Échec définitif après {MAX_ATTEMPT} nouvelles tentatives. "
                f"Dernière erreur : {last_error}",
                attempt=attempt
            ):
                break

finally:
    consumer.close()
    retry_producer.flush(10)
    dlt_producer.flush(10)