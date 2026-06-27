import json
import os
import time
import argparse
from pathlib import Path
from datetime import datetime, timezone

import snowflake.connector
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env", override=False)

TOPIC = "orders"
BATCH_SIZE = 200    # flush after this many messages
BATCH_TIMEOUT = 5   # or after this many seconds, whichever comes first

conn = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    password=os.environ["SNOWFLAKE_PASSWORD"],
    warehouse="ecommerce_wh",
    database="ecommerce",
    schema="raw",
)
cursor = conn.cursor()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "snowflake-loader",
    "auto.offset.reset": "earliest",   # if no committed offset exists, start from the beginning
    "enable.auto.commit": False,        # we commit manually, only after a successful Snowflake write
})
consumer.subscribe([TOPIC])


def flush_batch(batch):
    """Bulk-insert a batch of events into Snowflake using a single multi-row INSERT."""
    if not batch:
        return

    select_clauses = []
    flat_params = []
    for event in batch:
        select_clauses.append("SELECT %s, %s, %s, PARSE_JSON(%s)")
        flat_params.extend([
            event["event_type"],
            event["order_id"],
            datetime.fromtimestamp(event["emitted_at"], tz=timezone.utc),
            json.dumps(event["payload"]),
        ])

    union_query = " UNION ALL ".join(select_clauses)
    cursor.execute(
        f"""
        INSERT INTO streamed_order_events (event_type, order_id, emitted_at, payload)
        {union_query}
        """,
        flat_params,
    )
    print(f" Flushed {len(batch)} events to Snowflake.")


def run(max_runtime_seconds=None):
    batch = []
    last_flush = time.time()
    start_time = time.time()

    print("Listening for order events... (Ctrl + C to Stop)")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                if batch and (time.time() - last_flush) >= BATCH_TIMEOUT:
                    flush_batch(batch)
                    consumer.commit()
                    batch = []
                    last_flush = time.time()
            elif msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Consumer error: {msg.error()}")
            else:
                value = json.loads(msg.value().decode("utf-8"))
                batch.append(value)

                time_to_flush = (time.time() - last_flush) >= BATCH_TIMEOUT
                size_to_flush = len(batch) >= BATCH_SIZE

                if size_to_flush or time_to_flush:
                    flush_batch(batch)
                    consumer.commit()
                    batch = []
                    last_flush = time.time()

            if max_runtime_seconds and (time.time() - start_time) >= max_runtime_seconds:
                print(f"Reached max runtime of {max_runtime_seconds}s, flushing remaining and exiting.")
                flush_batch(batch)
                consumer.commit()
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-runtime-seconds", type=int, default=None)
    args = parser.parse_args()

    try:
        run(max_runtime_seconds=args.max_runtime_seconds)
    finally:
        cursor.close()
        conn.close()
