import json
import math
from confluent_kafka import Consumer, Producer

customer_config = {
    "bootstrap.servers":"localhost:9092,localhost:9093,localhost:9094",
    "group.id":"E-Shop-python-orders-group2",
    "auto.offset.reset":"earliest",
    "enable.auto.commit":False
}


producer_config = {
    "bootstrap.servers": "localhost:9092,localhost:9093,localhost:9094",
    "client.id" : "E-Shop-dlt-producer",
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
        print(f"Erreur de livraison DLT : {error}") 
    else:
        delivery_result["delivered"]=True
        print( 
            f"Message publié dans {message.topic()} " 
            f"partition={message.partition()} " 
            f"offset={message.offset()}" 
        ) 


consumer = Consumer(customer_config)
producer = Producer(producer_config)

consumer.subscribe(["orders"])

allowed_status = ["PAID","PENDING","DELIVERED"]

required_fields = [ 
            "order_id", 
            "customer_id", 
            "amount", 
            "status" 
        ]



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
            print(
                    f"Commande valide: {data.get("order_id")},"
                    f"Client: {data.get("customer_id")},"
                    f"Montant: {data.get("amount")},"
                    f"Status: {data.get("status")}"
                )
            try:
                consumer.commit(message=msg, asynchronous=False)
                print(f"Offset validé pour la commande {data.get("order_id")}")

            except Exception as e:
                print(f"Erreur lors du commit : {e}")
                print("Arrêt du consommateur.")
                break

        else:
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
                producer.produce(
                    topic="orders-dlt",
                    key = dlt_key,
                    value=json.dumps(dlt_message, ensure_ascii=False),
                    on_delivery = delivery_report
                )

            except BufferError as e:
                print(f"File du producteur saturée : {e}") 

            except Exception as e:
                print(f"Erreur lors de la publication DLT : {e}") 

            remaining = producer.flush(10)

            if remaining==0 and delivery_result["delivered"]:
                print("Confirmation de publication DLT reçue.")

                try:
                    input("click entrer pour valider l'offset: ")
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
    producer.flush(10)
