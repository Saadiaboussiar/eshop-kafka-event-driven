

def process_payment(order, attempt=0):
    
    failures_required = order.get("simulate_failures",0)

    if attempt < failures_required:
        raise ConnectionError("Service de paiement temporairement indisponible")

    print(
        "PAIEMENT ACCEPTÉ | " 
        f"Commande={order['order_id']} | " 
        f"Montant={order['amount']}" 
    )

    return True