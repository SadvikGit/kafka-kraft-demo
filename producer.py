from confluent_kafka import Producer
import uuid
import json

def delivery_report(err, msg):
    if err:
        print(f"❌Delivery Failed: {err}")
    else:
        print(f"✅Delivered {msg.value().decode("utf-8")}")

producer_connfig = {
    'bootstrap.servers': 'localhost:9092'
    }

producer = Producer(producer_connfig)

order = {
    "order_id": str(uuid.uuid4()),
    "user": "dj",
    "item": "Chicken shwarma",
    "quantity": 2
}

value = json.dumps(order).encode("utf-8")

producer.produce(
    topic="orders", 
    value=value,
    callback=delivery_report)

producer.flush()


