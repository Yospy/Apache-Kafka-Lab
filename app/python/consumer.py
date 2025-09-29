#!/usr/bin/env python3
import json
import os
import signal
import sys
import time
from typing import Dict, List

import click
from kafka import KafkaConsumer, TopicPartition
from kafka.consumer.subscription_state import ConsumerRebalanceListener


@click.command()
@click.option("--bootstrap", default=lambda: os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"), show_default=True,
              help="Kafka bootstrap servers, e.g. localhost:29092")
@click.option("--topic", default="my-events", show_default=True, help="Topic to consume")
@click.option("--group", default="lab-consumers", show_default=True, help="Consumer group.id")
@click.option("--commit-every", default=10, show_default=True, help="Commit offsets after N messages")
@click.option("--commit-sec", default=5.0, show_default=True, help="Commit offsets at least every N seconds")
@click.option("--from-beginning/--from-latest", default=True, show_default=True,
              help="Start at earliest if no commit exists")
def main(bootstrap: str, topic: str, group: str, commit_every: int, commit_sec: float, from_beginning: bool):
    """
    Basic consumer that prints partition, offset, key, value and does manual commits.
    Demonstrates replay vs processed position by controlling commits.
    """
    print(f"Connecting consumer to {bootstrap}; topic={topic}; group={group}")

    class RebalanceListener(ConsumerRebalanceListener):
        def on_partitions_revoked(self, revoked):
            parts = ", ".join(f"{p.topic}[{p.partition}]" for p in revoked) or "<none>"
            print(f"Revoked: {parts}")

        def on_partitions_assigned(self, assigned):
            parts = ", ".join(f"{p.topic}[{p.partition}]" for p in assigned) or "<none>"
            print(f"Assigned: {parts}")

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest" if from_beginning else "latest",
        key_deserializer=lambda b: b.decode("utf-8") if b is not None else None,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")) if b is not None else None,
    )

    consumer.subscribe([topic], listener=RebalanceListener())

    running = True

    def _sigint(sig, frame):
        nonlocal running
        print("\nStopping consumer...")
        running = False

    signal.signal(signal.SIGINT, _sigint)

    last_commit_time = time.time()
    since_commit = 0

    try:
        while running:
            msg = consumer.poll(timeout_ms=500)
            if not msg:
                # periodic time-based commit
                if time.time() - last_commit_time >= commit_sec and since_commit > 0:
                    consumer.commit()
                    print(f"Committed after {since_commit} messages")
                    since_commit = 0
                    last_commit_time = time.time()
                continue

            for tp, records in msg.items():
                for record in records:
                    print(
                        f"{record.topic}[{record.partition}]@{record.offset} key={record.key} value={record.value}"
                    )
                    since_commit += 1
                    if since_commit >= commit_every:
                        consumer.commit()
                        print(f"Committed after {since_commit} messages")
                        since_commit = 0
                        last_commit_time = time.time()
    finally:
        try:
            if since_commit > 0:
                consumer.commit()
                print(f"Final commit after {since_commit} messages")
        finally:
            consumer.close()
            print("Consumer closed.")


if __name__ == "__main__":
    main()
