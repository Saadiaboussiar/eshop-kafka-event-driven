import json
import math
from confluent_kafka import Consumer, Producer
from python.services.payment_service import process_payment
from datetime import datetime, timedelta, timezone 


customer_config = {
    "bootstrap.servers":"localhost:9092,localhost:9093,localhost:9094",
    "group.id":"E-Shop-python-orders-group",
    "auto.offset.reset":"earliest",
    "enable.auto.commit":False
}


dlt_producer_config = {
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "client.id" : "E-Shop-dlt-producer",
    "acks":"all",
    "enable.idempotence":True
}

retry_producer_config = {
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "client.id" : "E-Shop-retry-producer",
    "acks":"all",
    "enable.idempotence":True
}



delivery_result = { 
    "delivered": False, 
    "error": None 
} 

def delivery_report(error,message):
    if error is not None:
        delivery_result["error"] = str(error)
        print(f"Erreur de livraison : {error}") 
    else:
        delivery_result["delivered"]=True
        print( 
            f"Message publié dans {message.topic()} " 
            f"partition={message.partition()} " 
            f"offset={message.offset()}" 
        ) 


consumer = Consumer(customer_config)
dlt_producer = Producer(dlt_producer_config)
retry_producer = Producer(retry_producer_config)


consumer.subscribe(["orders"])

allowed_status = ["PAID","PENDING","DELIVERED"]

required_fields = [ 
            "order_id", 
            "customer_id", 
            "amount", 
            "status" 
        ]


delay_seconds = {
    1:5,
    2:15,
    3:30
}


try:
    while True:

        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Erreur : {msg.error()}")
            continue

        raw_value = msg.value()
        errors = []
        data = None

        try:

            
            if raw_value is None:
                raise ValueError("Message sans contenu")
            
            data = json.loads(raw_value.decode("utf-8"))

            if not isinstance(data,dict):
                data=None
                raise ValueError("L'événement JSON doit être un objet")
                
            
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as e: 
            errors.append(f"Erreur de format : {e}") 
            

        original_topic = msg.topic()
        original_partition = msg.partition()
        original_offset = msg.offset()
        
        original_key = (
            msg.key().decode("utf-8", errors="replace")
            if msg.key() is not None else None
        )
        original_value = (
            raw_value.decode("utf-8", errors="replace")
            if raw_value is not None else None
        )
    

        if data is not None:
            for field in required_fields:
                if (
                    field not in data
                    or data[field] is None
                    or (isinstance(data[field],str) and data[field].strip()=="")
                ):
                    errors.append(f"Champ obligatoire manquant ou vide : {field}")

            amount = data.get("amount")
            if (
                not isinstance(amount, (int, float))
                or isinstance(amount, bool)
                or not math.isfinite(amount)
                or amount <= 0
            ):
                errors.append("Le montant doit être numérique, fini et strictement positif")

            status = data.get("status")
            if not isinstance(status, str) or status not in allowed_status:
                errors.append("Statut de commande invalide")

        

        if not errors:
            

            try:
                process_payment(data, attempt=0)
                payment_ok = True

            except ConnectionError as e:
                print(f"Erreur temporaire de paiement : {e}")
                payment_ok = False
            

            if payment_ok:
                print(
                        f"Commande valide: {data.get("order_id")},"
                        f"Client: {data.get("customer_id")},"
                        f"Montant: {data.get("amount")},"
                        f"Status: {data.get("status")}"
                    )
                try:
                    consumer.commit(message=msg, asynchronous=False)
                    print(f"Offset validé pour la commande {data.get('order_id')}")
                except Exception as e:
                    print(f"Erreur lors du commit : {e}")
                    print("Arrêt du consommateur.")
                    break
            else:
                next_attempt = 1

                next_retry_at = (
                    datetime.now(timezone.utc) + timedelta(seconds=delay_seconds[next_attempt])
                ).isoformat()

                retry_message = {
                    "order" : data,
                    "attempt":next_attempt,
                    "next_retry_at" :next_retry_at,
                    "original_topic":original_topic,
                    "original_partition":original_partition,
                    "original_offset": original_offset,
                    "original_key" : original_key
                }

                retry_key = f"{original_topic}:{original_partition}:{original_offset}"
                
                delivery_result["delivered"]=False
                delivery_result["error"] = None
                
                try:
                    retry_producer.produce(
                        topic="orders-retry",
                        key=retry_key,
                        value = json.dumps(retry_message,ensure_ascii=False),
                        on_delivery = delivery_report
                    )

                except BufferError as e:
                    print(f"File du producteur saturée : {e}") 
                
                except Exception as e:
                    print(f"Erreur lors de la publication RETRY : {e}") 
                    
                retry_remaining = retry_producer.flush(10)
                
                if retry_remaining==0 and delivery_result["delivered"]:
                    print("Confirmation de publication RETRY reçue.")
                    
                    try:
                        consumer.commit(message=msg, asynchronous=False)
                        print("Offset source validé.") 
                                         
                    except Exception as e:
                        print(f"Erreur lors du commit de l'offset source (retry) : {e}") 
                        print("Arrêt du consommateur pour éviter une progression non maîtrisée.") 
                        break
                else:
                    print("Échec de la publication dans le RETRY.")
                    print("Offset source non validé.") 
                    break

        else:

            dlt_message = {
                "original_topic": original_topic,
                "original_partition": original_partition,
                "original_offset": original_offset,
                "original_key": original_key,
                "error": " ; ".join(errors),
                "original_value": original_value
            }

            dlt_key = f"{original_topic}:{original_partition}:{original_offset}"
            
            delivery_result["delivered"]=False
            delivery_result["error"]=None

            try:
                dlt_producer.produce(
                    topic="orders-dlt",
                    key = dlt_key,
                    value=json.dumps(dlt_message, ensure_ascii=False),
                    on_delivery = delivery_report
                )

            except BufferError as e:
                print(f"File du producteur saturée : {e}") 

            except Exception as e:
                print(f"Erreur lors de la publication DLT : {e}") 

            remaining = dlt_producer.flush(10)

            if remaining==0 and delivery_result["delivered"]:
                print("Confirmation de publication DLT reçue.")

                try:
                    consumer.commit(message=msg, asynchronous=False)
                    print("Offset source validé.") 
                     

                except Exception as e:
                    print(f"Erreur lors du commit de l'offset source : {e}") 
                    print("Arrêt du consommateur pour éviter une progression non maîtrisée.") 
                    break

            else:
                print("Échec de la publication dans le DLT.")
                print("Offset source non validé.") 
                break



                               
finally:
    consumer.close()
    dlt_producer.flush(10)
