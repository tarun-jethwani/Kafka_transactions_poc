"""Account-graph seeder for the hop-classifier POC.

Generates a deterministic universe of bank accounts where each account has a
list of direct counterparties (hop1) and counterparties-of-counterparties
(hop2). The same parquet file is consumed by:

  - the producer  (so generated transactions actually match the universe)
  - the Spark job (for the broadcast-join lookup)

Outputs:
  - <out_dir>/accounts.parquet  - schema (account_number, hop1, hop2)
  - <out_dir>/accounts.csv      - same data, hop arrays joined with '|'
  - <out_dir>/.seeded           - marker file so re-runs become no-ops

Re-run with --force to overwrite.
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from faker import Faker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("seed")

ARRAY_DELIM = "|"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Seed account graph for hop-classifier POC")
    p.add_argument("--num-accounts", type=int, default=1000)
    p.add_argument("--hop1-cap", type=int, default=10)
    p.add_argument("--hop2-cap", type=int, default=30)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out-dir", type=Path, default=Path("/data"))
    p.add_argument(
        "--force", action="store_true",
        help="Regenerate even if the marker file exists.",
    )
    return p.parse_args()


def generate_iban_universe(num: int, faker: Faker) -> list[str]:
    """Mint `num` distinct IBANs deterministically."""
    seen: set[str] = set()
    # Faker.iban() can collide; loop until we have enough.
    safety = max(num * 10, 1000)
    while len(seen) < num and safety > 0:
        seen.add(faker.iban())
        safety -= 1
    if len(seen) < num:
        raise RuntimeError(
            f"could not generate {num} unique IBANs (got {len(seen)}); "
            "raise --seed or check faker version"
        )
    # Sort for deterministic order across runs with the same seed.
    return sorted(seen)


def build_hop1(
    accounts: list[str], cap: int, rng: random.Random,
) -> dict[str, list[str]]:
    """For each account, pick up to `cap` distinct other accounts (excluding self)."""
    hop1: dict[str, list[str]] = {}
    for a in accounts:
        candidates = [x for x in accounts if x != a]
        k = min(cap, len(candidates))
        hop1[a] = rng.sample(candidates, k)
    return hop1


def build_hop2(
    accounts: list[str],
    hop1: dict[str, list[str]],
    cap: int,
) -> dict[str, list[str]]:
    """hop2(A) = (union of hop1(B) for B in hop1(A)) - {A} - hop1(A), truncated to cap."""
    hop2: dict[str, list[str]] = {}
    for a in accounts:
        reach: set[str] = set()
        for b in hop1[a]:
            reach.update(hop1[b])
        reach.discard(a)
        reach -= set(hop1[a])
        ordered = sorted(reach)
        if len(ordered) > cap:
            ordered = ordered[:cap]
        hop2[a] = ordered
    return hop2


def write_parquet(
    path: Path,
    accounts: list[str],
    hop1: dict[str, list[str]],
    hop2: dict[str, list[str]],
) -> None:
    table = pa.table(
        {
            "account_number": pa.array(accounts, type=pa.string()),
            "hop1": pa.array([hop1[a] for a in accounts], type=pa.list_(pa.string())),
            "hop2": pa.array([hop2[a] for a in accounts], type=pa.list_(pa.string())),
        }
    )
    pq.write_table(table, path)
    log.info("wrote %s (%d rows)", path, len(accounts))


def write_csv(
    path: Path,
    accounts: list[str],
    hop1: dict[str, list[str]],
    hop2: dict[str, list[str]],
) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["account_number", "hop1", "hop2"])
        for a in accounts:
            w.writerow([a, ARRAY_DELIM.join(hop1[a]), ARRAY_DELIM.join(hop2[a])])
    log.info("wrote %s", path)


def main() -> int:
    args = parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    marker = args.out_dir / ".seeded"

    if marker.exists() and not args.force:
        log.info("marker %s exists; skipping (re-run with --force to regenerate)", marker)
        return 0

    rng = random.Random(args.seed)
    Faker.seed(args.seed)
    faker = Faker()

    log.info(
        "generating universe: num_accounts=%d hop1_cap=%d hop2_cap=%d seed=%d",
        args.num_accounts, args.hop1_cap, args.hop2_cap, args.seed,
    )
    accounts = generate_iban_universe(args.num_accounts, faker)
    hop1 = build_hop1(accounts, args.hop1_cap, rng)
    hop2 = build_hop2(accounts, hop1, args.hop2_cap)

    avg_h1 = sum(len(v) for v in hop1.values()) / len(accounts)
    avg_h2 = sum(len(v) for v in hop2.values()) / len(accounts)
    log.info("graph stats: avg_hop1=%.1f avg_hop2=%.1f", avg_h1, avg_h2)

    write_parquet(args.out_dir / "accounts.parquet", accounts, hop1, hop2)
    write_csv(args.out_dir / "accounts.csv", accounts, hop1, hop2)
    marker.write_text(
        f"num_accounts={args.num_accounts}\n"
        f"hop1_cap={args.hop1_cap}\n"
        f"hop2_cap={args.hop2_cap}\n"
        f"seed={args.seed}\n"
    )
    log.info("done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
