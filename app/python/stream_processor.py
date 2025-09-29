#!/usr/bin/env python3
import json
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone

import click
from kafka import KafkaConsumer, KafkaProducer


def utc_ts_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


@click.command()
@click.option("--bootstrap", default=lambda: os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"), show_default=True,
              help="Kafka bootstrap servers, e.g. localhost:29092")
@click.option("--input-topic", default="my-events", show_default=True, help="Input topic to read from")
@click.option("--output-topic", default="my-aggregates", show_default=True, help="Output topic to write aggregates")
@click.option("--group", default="lab-processor", show_default=True, help="Consumer group.id for the processor")
@click.option("--commit-every", default=20, show_default=True, help="Commit offsets after N input messages")
def main(bootstrap: str, input_topic: str, output_topic: str, group: str, commit_every: int):
    """
    Stateful stream processor: keeps per-user counts from my-events and publishes to my-aggregates.
    Uses user_id as key to ensure per-key ordering and correct state updates.
    """
    print(f"Processor connecting to {bootstrap}; in={input_topic}; out={output_topic}; group={group}")

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=lambda b: b.decode("utf-8") if b is not None else None,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")) if b is not None else None,
    )
    consumer.subscribe([input_topic])

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks='all',
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
    )

    # in-memory state: counts per user_id
    counts = defaultdict(lambda: {"total": 0, "page_view": 0, "add_to_cart": 0, "purchase": 0})

    running = True

    def _sigint(sig, frame):
        nonlocal running
        print("\nStopping processor...")
        running = False

    signal.signal(signal.SIGINT, _sigint)

    processed_since_commit = 0

    try:
        while running:
            records = consumer.poll(timeout_ms=500)
            if not records:
                continue

            for tp, batch in records.items():
                for record in batch:
                    value = record.value or {}
                    user_id = value.get("user_id") or record.key
                    event_type = value.get("event_type", "unknown")
                    if not user_id:
                        continue

                    st = counts[user_id]
                    st["total"] += 1
                    if event_type in st:
                        st[event_type] += 1

                    out = {
                        "user_id": user_id,
                        "counts": st,
                        "last_event_ts": value.get("ts", utc_ts_ms()),
                        "source": {
                            "topic": record.topic,
                            "partition": record.partition,
                            "offset": record.offset,
                        },
                    }

                    md = producer.send(output_topic, key=user_id, value=out)
                    processed_since_commit += 1

                    if processed_since_commit >= commit_every:
                        producer.flush()
                        consumer.commit()
                        print(
                            f"Committed after {processed_since_commit} msgs; last out {output_topic} key={user_id} counts={st}"
                        )
                        processed_since_commit = 0
    finally:
        try:
            if processed_since_commit > 0:
                producer.flush()
                consumer.commit()
                print(f"Final commit after {processed_since_commit} msgs")
        finally:
            consumer.close()
            producer.close()
            print("Processor closed.")


if __name__ == "__main__":
    main()

