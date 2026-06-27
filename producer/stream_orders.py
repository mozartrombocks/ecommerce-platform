import csv
import json
import time
import os
from pathlib import Path
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

TOPIC = "orders"
DATA_DIR = Path(__file__).resolve().parent.parent / "data" / "olist"
DELAY_SECONDS = float(os.environ.get("PRODUCER_DELAY", 0.02))

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer = lambda v : json.dumps(v).encode("utf-8"),
    key_serializer = lambda k : k.encode("utf-8") if k else None,
    acks = "all",   # wait for the broker to confirm the write - durability over speed
    retries = 3,
)

def load_reviews_by_order():
    """Index reviews by order_id for quick lookup while streaming orders,"""
    reviews = {}
    with open(DATA_DIR / "olist_order_reviews_dataset.csv", newline = "", encoding = "utf-8") as f:
        for row in csv.DictReader(f):
            reviews[row["order_id"]] = row
        return reviews

def emit(event_type, order_id, payload):
    """Wrap every messsage in a consistent envelope so the consumer can branch on event_type"""
    envelope = {
        "event_type": event_type,
        "order_id": order_id,
        "emitted_at": time.time(),
        "payload": payload,
    }
    producer.send(TOPIC, key = order_id, value = envelope)

def stream_orders():
    reviews_by_order = load_reviews_by_order()
    orders_path = DATA_DIR / "olist_orders_dataset.csv"

    with open(orders_path, newline = "", encoding = "utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader):
            order_id = row["order_id"]

            # Event 1: order placed
            emit("order_placed", order_id, row)
            time.sleep(DELAY_SECONDS)

            # Event 2: order delivered (only if the data shows a delivery happened)
            if row.get("order_delivered_customer_data"):
                emit("order_delivered", order_id, {
                    "order_id": order_id,
                    "delivered_at": row["order_delivered_customer_data"],
                })
                time.sleep(DELAY_SECONDS)

            # Event 3: order reviewed (only if a review exists for this order)
            review = reviews_by_order.get(order_id)
            if review:
                emit("order_reviewed", order_id, review)
                time.sleep(DELAY_SECONDS)
            if i % 500 == 0:
                print(f"Streamed {i} orders...")
                producer.flush()
    producer.flush()
    print("Finished streaming all orders")

if __name__ == "__main__":
    stream_orders()
