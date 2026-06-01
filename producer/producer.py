from faker import Faker
from kafka import KafkaProducer
import json, time, random
from datetime import datetime
import os

fake = Faker()
producer = KafkaProducer(
    bootstrap_servers=os.getenv('KAFKA_BROKER', 'localhost:9092'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: str(k).encode('utf-8')
)

# Données de référence fixes
STORES = [
    {"store_id": 1, "nom": "Magasin Casablanca", "ville": "Casablanca"},
    {"store_id": 2, "nom": "Magasin Rabat",      "ville": "Rabat"},
    {"store_id": 3, "nom": "Magasin Marrakech",  "ville": "Marrakech"}
]

PRODUCTS = [
    {"product_id": 1, "nom": "Laptop",    "categorie": "Electronique", "prix": 8000},
    {"product_id": 2, "nom": "Telephone", "categorie": "Electronique", "prix": 3000},
    {"product_id": 3, "nom": "Bureau",    "categorie": "Mobilier",     "prix": 1500},
    {"product_id": 4, "nom": "Chaise",    "categorie": "Mobilier",     "prix": 500},
    {"product_id": 5, "nom": "Imprimante","categorie": "Electronique", "prix": 1200}
]

def send_reference_data():
    """Envoie les données de référence une seule fois"""
    for store in STORES:
        producer.send('ecommerce.stores', key=store['store_id'], value=store)
    for product in PRODUCTS:
        producer.send('ecommerce.products', key=product['product_id'], value=product)
    producer.flush()
    print("Données de référence envoyées ")

def generate_customer():
    customer_id = fake.uuid4()
    return {
        "customer_id": customer_id,
        "nom": fake.name(),
        "email": fake.email(),
        "ville": random.choice(["Casablanca", "Rabat", "Marrakech"]),
        "date_inscription": fake.date_this_year().isoformat()
    }

def generate_order(customer_id):
    return {
        "order_id": fake.uuid4(),
        "customer_id": customer_id,
        "store_id": random.randint(1, 3),
        "order_date": datetime.now().isoformat()
    }

def generate_order_item(order_id):
    product = random.choice(PRODUCTS)
    quantite = random.randint(1, 5)
    return {
        "item_id": fake.uuid4(),
        "order_id": order_id,
        "product_id": product["product_id"],
        "quantite": quantite,
        "prix_total": product["prix"] * quantite
    }

# Envoie données de référence au démarrage
send_reference_data()

print("Démarrage du streaming... ")

while True:
    # Génère un customer
    customer = generate_customer()
    producer.send('ecommerce.customers',
                  key=customer['customer_id'],
                  value=customer)

    # Génère une commande pour ce customer
    order = generate_order(customer['customer_id'])
    producer.send('ecommerce.orders',
                  key=customer['customer_id'],
                  value=order)

    # Génère 1 à 3 items pour cette commande
    for _ in range(random.randint(1, 3)):
        item = generate_order_item(order['order_id'])
        producer.send('ecommerce.order_items',
                      key=order['order_id'],
                      value=item)

    producer.flush()
    print(f"Message envoyé - customer_id: {customer['customer_id']}")
    time.sleep(0.5)