"""Banking transaction event producer.

Generates synthetic banking transactions and publishes them to the
`banking-transactions` Kafka topic as JSON.

Each event has exactly three fields:
    - origin_bank_account_number      (IBAN, used as the message key)
    - destination_bank_account_number (IBAN)
    - payment                         (float, currency-agnostic for the POC)

The message key is the origin account number so that all transactions
originating from the same account land on the same partition (preserving
per-account ordering downstream).
"""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import sys
import time
from dataclasses import asdict, dataclass

from confluent_kafka import Producer
from dotenv import load_dotenv
from faker import Faker

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "banking-transactions")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "5"))
CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "banking-producer")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("producer")


@dataclass
class Transaction:
    origin_bank_account_number: str
    destination_bank_account_number: str
    payment: float


def make_transaction(faker: Faker) -> Transaction:
    origin = faker.iban()
    destination = faker.iban()
    # Avoid self-transfers; vanishingly rare with random IBANs but cheap to guard.
    while destination == origin:
        destination = faker.iban()
    return Transaction(
        origin_bank_account_number=origin,
        destination_bank_account_number=destination,
        payment=round(random.uniform(1.0, 10_000.0), 2),
    )


def delivery_report(err, msg) -> None:
    if err is not None:
        log.error("delivery failed: key=%s err=%s", msg.key(), err)
        return
    log.info(
        "produced topic=%s partition=%d offset=%d key=%s",
        msg.topic(),
        msg.partition(),
        msg.offset(),
        msg.key().decode() if msg.key() else None,
    )


def main() -> None:
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": CLIENT_ID,
            "linger.ms": 50,
            "enable.idempotence": True,
        }
    )
    faker = Faker()
    interval = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 0.0
    stop = False

    def handle_signal(signum, _frame):
        nonlocal stop
        log.info("received signal %s, draining...", signum)
        stop = True

    signal.signal(signal.SIGINT, handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, handle_signal)

    log.info(
        "producing to topic=%s broker=%s rate=%.2f events/sec (Ctrl+C to stop)",
        TOPIC,
        BOOTSTRAP_SERVERS,
        EVENTS_PER_SECOND,
    )

    try:
        while not stop:
            txn = make_transaction(faker)
            payload = json.dumps(asdict(txn), separators=(",", ":")).encode("utf-8")
            key = txn.origin_bank_account_number.encode("utf-8")

            try:
                producer.produce(
                    topic=TOPIC,
                    key=key,
                    value=payload,
                    on_delivery=delivery_report,
                )
            except BufferError:
                # Local queue is full; let librdkafka drain before retrying.
                producer.poll(0.5)
                continue

            producer.poll(0)
            if interval > 0:
                time.sleep(interval)
    finally:
        remaining = producer.flush(timeout=10)
        if remaining:
            log.warning("%d messages still in queue at shutdown", remaining)
        log.info("producer stopped")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        log.exception("fatal error")
        sys.exit(1)
