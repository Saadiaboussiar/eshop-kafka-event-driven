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
    # ===== Valides dès le départ (paiement accepté, pas de Retry) =====
    {
        "order_id": "ORD-5001",
        "customer_id": "C001",
        "amount": 480,
        "status": "PAID",
        "simulate_failures": 0
    },
    {
        "order_id": "ORD-5002",
        "customer_id": "C002",
        "amount": 150.50,
        "status": "PENDING"
        # pas de simulate_failures : équivalent à 0
    },

    # ===== Échec temporaire puis succès (passe par orders-retry) =====
    # Échoue 1 fois : succès à la 1re nouvelle tentative (après 5 s)
    {
        "order_id": "ORD-5003",
        "customer_id": "C003",
        "amount": 320,
        "status": "PAID",
        "simulate_failures": 1
    },
    # Échoue 2 fois : succès à la 2e nouvelle tentative (après 5 s puis 15 s)
    {
        "order_id": "ORD-5004",
        "customer_id": "C001",
        "amount": 275,
        "status": "DELIVERED",
        "simulate_failures": 2
    },
    # Échoue 3 fois : succès à la 3e nouvelle tentative (après 5 s, 15 s puis 30 s)
    {
        "order_id": "ORD-5005",
        "customer_id": "C002",
        "amount": 90,
        "status": "PAID",
        "simulate_failures": 3
    },

    # ===== Échec définitif après Retry (finit dans orders-dlt) =====
    # Échoue 4 fois : la tentative initiale et les 3 nouvelles tentatives
    {
        "order_id": "ORD-5006",
        "customer_id": "C003",
        "amount": 750,
        "status": "PAID",
        "simulate_failures": 4
    },

    # ===== Invalides (vont directement dans orders-dlt, sans Retry) =====
    # order_id absent
    {
        "customer_id": "C001",
        "amount": 120,
        "status": "PAID"
    },
    # montant négatif
    {
        "order_id": "ORD-5008",
        "customer_id": "C002",
        "amount": -50,
        "status": "PAID"
    },
    # statut invalide
    {
        "order_id": "ORD-5009",
        "customer_id": "C003",
        "amount": 200,
        "status": "UNKNOWN"
    },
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

