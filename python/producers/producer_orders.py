import json
from confluent_kafka import Producer

config = {
    "bootstrap.servers" : "localhost:9092,localhost:9093,localhost:9094",
    "client.id":"E-Shop-producer",
    "acks":"all",
    "enable.idempotence":True
}

producer = Producer(config)

orders = [
    
    { 
        "order_id": "ORD-5001", 
        "customer_id": "C001", 
        "amount": 480, 
        "status": "PAID", 
        "simulate_failures": 1 
    } 
    
]

def delivery_report(error, message):
    if error is not None:
        print(f"Erreur de livraison: {error}")

    else:
        print(
            f"Message livré: topic={message.topic()},"
            f"partition={message.partition()},"
            f"offset={message.offset()}"
        )
    

for order in orders:
    key = order["customer_id"]
    value=json.dumps(order)

    producer.produce(
        topic="orders",
        key=key,
        value=value,
        on_delivery=delivery_report
    )
    producer.poll(0)

remaining = producer.flush(10)

if remaining==0:
    print("Toutes les publications ont été traitées.")
else:
    print(f"{remaining} message(s) encore en attente.")

