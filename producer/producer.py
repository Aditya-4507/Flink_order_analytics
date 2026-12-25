"""Sends one fake e-commerce order to the Kafka topic 'orders' every half second."""
import json
import random
import time
import uuid
from datetime import datetime, timedelta

from kafka import KafkaProducer

CATEGORIES = ["electronics", "fashion", "grocery", "books", "home"]


def make_order():
    order_time = datetime.now()
    if random.random() < 0.05:                      # 5% of orders arrive late, to test the watermark
        order_time -= timedelta(seconds=random.randint(1, 20))
    return {
        "order_id": str(uuid.uuid4()),
        "user_id": random.randint(1, 500),
        "category": random.choice(CATEGORIES),
        "amount": round(random.uniform(100, 20000), 2),
        "order_time": order_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }


if __name__ == "__main__":
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    while True:
        order = make_order()
        producer.send("orders", order)
        print(order)
        time.sleep(0.5)
