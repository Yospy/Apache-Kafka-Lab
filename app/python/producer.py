#!/usr/bin/env python3
import json
import os
import random
import signal
import string
import sys
import time
from datetime import datetime, timezone

import click
from kafka import KafkaProducer


def _utc_ts_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _random_user(n: int) -> str:
    return f"user-{random.randint(1, n)}"


def _random_page() -> str:
    pages = [
        "/home",
        "/search?q=shoes",
        "/product/1001",
        "/product/2002",
        "/cart",
        "/checkout",
    ]
    return random.choice(pages)


def _random_sku() -> str:
    return f"SKU-{random.randint(1000, 9999)}"


@click.command()
@click.option("--bootstrap", default=lambda: os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"), show_default=True,
              help="Kafka bootstrap servers, e.g. localhost:29092")
@click.option("--topic", default="my-events", show_default=True, help="Topic to produce events to")
@click.option("--rate", default=5.0, show_default=True, help="Events per second")
@click.option("--max-users", default=20, show_default=True, help="Number of distinct users for keys")
@click.option("--linger-ms", default=10, show_default=True, help="Kafka producer linger.ms")
def main(bootstrap: str, topic: str, rate: float, max_users: int, linger_ms: int):
    """
    Emits small JSON events to Kafka using user_id as the key to preserve per-key ordering.
    Event types: page_view (dominant), add_to_cart, purchase.
    """
    print(f"Connecting producer to {bootstrap}; topic={topic}; rate={rate}/s; users={max_users}")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks='all',
        linger_ms=linger_ms,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
    )

    running = True

    def _sigint(sig, frame):
        nonlocal running
        print("\nStopping producer...")
        running = False

    signal.signal(signal.SIGINT, _sigint)

    interval = 1.0 / rate if rate > 0 else 0
    i = 0
    try:
        while running:
            i += 1
            user_id = _random_user(max_users)
            event_type = random.choices(
                population=["page_view", "add_to_cart", "purchase"],
                weights=[0.7, 0.2, 0.1],
                k=1,
            )[0]
            payload = {
                "event_type": event_type,
                "user_id": user_id,
                "ts": _utc_ts_ms(),
            }
            if event_type == "page_view":
                payload["page"] = _random_page()
            elif event_type == "add_to_cart":
                payload["sku"] = _random_sku()
            elif event_type == "purchase":
                payload["sku"] = _random_sku()
                payload["amount"] = round(random.uniform(5.0, 150.0), 2)

            # key ensures per-user ordering via partitioning
            fut = producer.send(topic, key=user_id, value=payload)

            if i % 50 == 0:
                # occasionally block to surface errors early
                md = fut.get(timeout=5)
                print(f"Produced to {md.topic}[{md.partition}]@{md.offset} key={user_id} type={event_type}")

            if interval > 0:
                time.sleep(interval)

    finally:
        producer.flush()
        producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    main()

