"""Banking transaction event consumer.

Subscribes to `banking-transactions` and pretty-prints every message.
Useful as an end-to-end sanity check while developing the producer.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "banking-transactions")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "banking-consumer")
AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("consumer")


def main() -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": AUTO_OFFSET_RESET,
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([TOPIC])

    stop = False

    def handle_signal(signum, _frame):
        nonlocal stop
        log.info("received signal %s, shutting down...", signum)
        stop = True

    signal.signal(signal.SIGINT, handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_signal)

    log.info(
        "consuming topic=%s broker=%s group=%s offset_reset=%s (Ctrl+C to stop)",
        TOPIC,
        BOOTSTRAP_SERVERS,
        GROUP_ID,
        AUTO_OFFSET_RESET,
    )

    try:
        while not stop:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            key = msg.key().decode() if msg.key() else None
            raw = msg.value()
            try:
                value = json.loads(raw.decode("utf-8")) if raw is not None else None
            except (UnicodeDecodeError, json.JSONDecodeError):
                value = raw

            log.info(
                "topic=%s partition=%d offset=%d key=%s value=%s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                key,
                value,
            )
    finally:
        consumer.close()
        log.info("consumer closed")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.exception("fatal error")
        sys.exit(1)
