"""Banking transaction event producer with hop-aware sampling.

At startup the producer reads the seeded account universe from a parquet file
(produced by `seed/generate_accounts.py`). It then publishes synthetic
transactions to `banking-transactions` with a configurable distribution across
four outcome categories:

    MIX_HOP1            destination is in origin's hop1   -> Spark sees hop_n=1
    MIX_HOP2            destination is in origin's hop2   -> hop_n=2
    MIX_RELATED_NULL    known origin, unrelated destination -> hop_n=null
    MIX_UNKNOWN_ORIGIN  origin not in the universe         -> hop_n=null

Each event is logged with its expected hop_n so you can verify the Spark
enricher output line-by-line.

Each event JSON has exactly the three Phase 1 fields:
    origin_bank_account_number, destination_bank_account_number, payment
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
from pathlib import Path
from typing import Optional

import pyarrow.parquet as pq
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "banking-transactions")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "5"))
CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "banking-producer")
ACCOUNTS_PARQUET = os.getenv("ACCOUNTS_PARQUET", "/data/accounts.parquet")

MIX_HOP1 = float(os.getenv("MIX_HOP1", "0.4"))
MIX_HOP2 = float(os.getenv("MIX_HOP2", "0.3"))
MIX_RELATED_NULL = float(os.getenv("MIX_RELATED_NULL", "0.2"))
MIX_UNKNOWN_ORIGIN = float(os.getenv("MIX_UNKNOWN_ORIGIN", "0.1"))

CATEGORIES = ("hop1", "hop2", "related_null", "unknown_origin")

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


@dataclass
class AccountUniverse:
    """Pre-built lookup tables for fast per-event sampling."""

    accounts: list[str]
    hop1: dict[str, list[str]]
    hop2: dict[str, list[str]]
    unrelated: dict[str, list[str]]
    accounts_with_hop2: list[str]
    accounts_with_unrelated: list[str]


def load_universe(path: str) -> AccountUniverse:
    log.info("loading account universe from %s", path)
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(
            f"accounts parquet not found at {path}; run the seed-init job first"
        )

    table = pq.read_table(path)
    accounts: list[str] = table.column("account_number").to_pylist()
    hop1_lists: list[list[str]] = table.column("hop1").to_pylist()
    hop2_lists: list[list[str]] = table.column("hop2").to_pylist()

    hop1 = dict(zip(accounts, hop1_lists))
    hop2 = dict(zip(accounts, hop2_lists))

    account_set = set(accounts)
    unrelated: dict[str, list[str]] = {}
    for a in accounts:
        excluded = set(hop1[a]) | set(hop2[a]) | {a}
        unrelated[a] = [x for x in accounts if x not in excluded]

    accounts_with_hop2 = [a for a in accounts if hop2[a]]
    accounts_with_unrelated = [a for a in accounts if unrelated[a]]

    log.info(
        "loaded %d accounts (avg hop1=%.1f avg hop2=%.1f avg unrelated=%.1f)",
        len(accounts),
        sum(len(v) for v in hop1.values()) / len(accounts),
        sum(len(v) for v in hop2.values()) / len(accounts),
        sum(len(v) for v in unrelated.values()) / len(accounts),
    )
    return AccountUniverse(
        accounts=accounts,
        hop1=hop1,
        hop2=hop2,
        unrelated=unrelated,
        accounts_with_hop2=accounts_with_hop2,
        accounts_with_unrelated=accounts_with_unrelated,
    )


def normalize_mix(*weights: float) -> list[float]:
    s = sum(weights)
    if s <= 0:
        raise ValueError("mix weights must sum to a positive number")
    return [w / s for w in weights]


def pick_category(rng: random.Random, weights: list[float]) -> str:
    r = rng.random()
    cum = 0.0
    for c, w in zip(CATEGORIES, weights):
        cum += w
        if r < cum:
            return c
    return CATEGORIES[-1]


def mint_unknown_iban(known: set[str], rng: random.Random) -> str:
    """Mint an IBAN-shaped string guaranteed not to be in `known`.

    Uses ISO-3166 reserved code "ZZ" so the value is visually distinct from
    real Faker IBANs and easy to spot in logs / kafka-ui.
    """
    digits = "0123456789"
    while True:
        candidate = "ZZ" + "".join(rng.choices(digits, k=20))
        if candidate not in known:
            return candidate


def make_transaction(
    universe: AccountUniverse,
    known_set: set[str],
    rng: random.Random,
    weights: list[float],
) -> tuple[Transaction, Optional[int], str]:
    """Return (transaction, expected_hop_n, category)."""

    category = pick_category(rng, weights)

    if category == "hop1":
        origin = rng.choice(universe.accounts)
        dest = rng.choice(universe.hop1[origin])
        expected: Optional[int] = 1

    elif category == "hop2":
        if not universe.accounts_with_hop2:
            origin = rng.choice(universe.accounts)
            dest = rng.choice(universe.hop1[origin])
            return Transaction(origin, dest, _payment(rng)), 1, "hop2_fallback_to_hop1"
        origin = rng.choice(universe.accounts_with_hop2)
        dest = rng.choice(universe.hop2[origin])
        expected = 2

    elif category == "related_null":
        if not universe.accounts_with_unrelated:
            origin = rng.choice(universe.accounts)
            dest = mint_unknown_iban(known_set, rng)
            return Transaction(origin, dest, _payment(rng)), None, "related_null_fallback_unknown"
        origin = rng.choice(universe.accounts_with_unrelated)
        dest = rng.choice(universe.unrelated[origin])
        expected = None

    else:  # unknown_origin
        origin = mint_unknown_iban(known_set, rng)
        dest = rng.choice(universe.accounts)
        expected = None

    return Transaction(origin, dest, _payment(rng)), expected, category


def _payment(rng: random.Random) -> float:
    return round(rng.uniform(1.0, 10_000.0), 2)


def delivery_report(err, msg) -> None:
    if err is not None:
        log.error("delivery failed: key=%s err=%s", msg.key(), err)


def main() -> None:
    universe = load_universe(ACCOUNTS_PARQUET)
    known_set = set(universe.accounts)
    weights = normalize_mix(MIX_HOP1, MIX_HOP2, MIX_RELATED_NULL, MIX_UNKNOWN_ORIGIN)
    log.info(
        "mix weights (normalized): hop1=%.2f hop2=%.2f related_null=%.2f unknown_origin=%.2f",
        *weights,
    )

    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": CLIENT_ID,
            "linger.ms": 50,
            "enable.idempotence": True,
        }
    )
    rng = random.Random()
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
        TOPIC, BOOTSTRAP_SERVERS, EVENTS_PER_SECOND,
    )

    try:
        while not stop:
            txn, expected, category = make_transaction(universe, known_set, rng, weights)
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
                producer.poll(0.5)
                continue

            log.info(
                "produced category=%s key=%s dest=%s payment=%.2f expected_hop_n=%s",
                category,
                txn.origin_bank_account_number,
                txn.destination_bank_account_number,
                txn.payment,
                expected,
            )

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
