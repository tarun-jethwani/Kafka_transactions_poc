# banking-event-stream

A small POC that streams synthetic banking transactions through Apache Kafka
and enriches them in real time with a Spark Structured Streaming job that
classifies each transaction's destination as a 1-hop counterparty, a 2-hop
counterparty, or unrelated.

Each event is a single JSON message with three fields:

```json
{
  "origin_bank_account_number": "DE89370400440532013000",
  "destination_bank_account_number": "GB29NWBK60161331926819",
  "payment": 1234.56
}
```

Messages are keyed by `origin_bank_account_number`, so all transactions from
the same source account always land on the same partition.

The whole stack — Kafka (KRaft) + kafka-ui + account-graph seeder + Spark
master/worker/app + containerized producer/consumer — comes up with a single
`docker compose up -d` (or `.\run.ps1`), and is sized to run comfortably on
one laptop.

## What this does (and why you'd build it)

For each Kafka event the pipeline answers one question:

> Is the **destination** account a known direct counterparty of the **origin**
> (`hop_n=1`), a counterparty-of-a-counterparty (`hop_n=2`), or something
> unrelated/unknown (`hop_n=null`)?

This is the core lookup behind a number of real banking workloads:

- **AML transaction monitoring** — flag "round-tripping" / layering by
  spotting funds bouncing through the same 2-hop neighbourhood.
- **Beneficiary risk tagging** — score every payment by its proximity to
  the customer's known network.
- **KYC enhanced due diligence** — alert when a customer suddenly transacts
  with someone outside their established network.

## Hop-cap sizing (what the numbers mean)

The seeded graph caps each account at `HOP1_CAP=10` direct counterparties and
`HOP2_CAP=30` second-degree counterparties. In real banks:

- Hop1 typically ranges from ~5–50 unique counterparties for a retail
  customer up to thousands for a corporate. 10 is on the low end but
  intentional — it keeps the demo tight and small enough to print.
- Hop2 explodes combinatorially: with hop1=10 and average out-degree=10
  the *theoretical* hop2 can reach ~100. Production caps either by
  recency-weighted top-N or by storing the graph in Neo4j/JanusGraph and
  answering queries on-demand.
- Banks rarely precompute past **2 hops** because, by hop3, most accounts
  connect to most of the universe (the small-world effect) and the signal
  collapses.

## Architecture

```mermaid
flowchart LR
    seedInit[seed-init<br/>generate_accounts.py] -->|writes| acctsParquet["data/accounts.parquet<br/>account, hop1[], hop2[]"]
    seedInit -->|writes| acctsCsv["data/accounts.csv<br/>human-readable"]

    acctsParquet -->|read at startup| producer[producer<br/>weighted hop-mix]
    producer -->|JSON| rawTopic["banking-transactions<br/>3 partitions"]

    rawTopic --> sparkApp[spark-app<br/>hop_enricher.py]
    acctsParquet -->|broadcast join| sparkApp
    sparkApp -->|writeStream| enrichedTopic["banking-transactions-enriched<br/>3 partitions"]

    enrichedTopic --> consumer[consumer]
    enrichedTopic --> kafkaUI[kafka-ui :8080]
    rawTopic --> kafkaUI

    sparkMaster[spark-master :8081] --- sparkWorker[spark-worker]
    sparkMaster -.runs.- sparkApp
```

- **Kafka**: single broker in **KRaft mode** (no Zookeeper). Two listeners:
  `INTERNAL` (`kafka:19092`, used inside the docker network) and `EXTERNAL`
  (`localhost:9092`, used by anything on your Windows host).
- **kafka-init**: one-shot container that creates `banking-transactions` and
  `banking-transactions-enriched` (3 partitions each) on first startup, then
  exits.
- **seed-init**: one-shot container that generates `data/accounts.parquet`
  with the account graph the producer samples from and the Spark job joins
  against. Short-circuits on subsequent runs via a `.seeded` marker.
- **producer / consumer**: slim Python containers. The producer samples
  transactions from the seeded universe with a configurable hop mix; the
  consumer tails `banking-transactions-enriched` and prints each message with
  its `hop_n`.
- **spark-master + spark-worker + spark-app**: a Spark Standalone cluster
  (1 master + 1 worker) plus a client-mode driver running `hop_enricher.py`.
- **kafka-ui** at <http://localhost:8080>: browse topics, partitions and
  message contents.

## Prerequisites

- **Docker Desktop** for Windows with the WSL2 backend (the default).
  This is all you need to run the stack.
- **PowerShell**.
- **Python 3.10+** (optional) — only if you want to run `seed/generate_accounts.py`
  or `producer/producer.py` directly on the host for debugging. Everything
  runs in containers by default.

Verify:

```powershell
docker --version
docker compose version
```

## Quick start

```powershell
cd C:\Users\Lenovo\Desktop\kafka_transaction_poc
docker compose up -d
```

Or use the PowerShell wrapper (also launches Docker Desktop if it isn't
already running, waits for the daemon, and prints the service URLs):

```powershell
.\run.ps1                                  # same as 'docker compose up -d --build' + status
.\run.ps1 -Action logs -Service consumer   # tail enriched events
.\run.ps1 -Action logs -Service spark-app  # tail the streaming job
.\run.ps1 -Action down                     # stop (keep data)
.\run.ps1 -Action nuke                     # stop + wipe data + wipe checkpoints
.\run.ps1 -Action rebuild                  # rebuild images after Dockerfile/app edits
```

The dependency graph in `docker-compose.yml` brings services up in this
order automatically:

1. `kafka` — waits for its healthcheck to go green.
2. `kafka-init` — creates `banking-transactions` and
   `banking-transactions-enriched`, then exits.
3. `seed-init` — generates `data/accounts.parquet` (and `accounts.csv`),
   writes a `.seeded` marker, then exits.
4. `spark-master` and `spark-worker` — cluster comes online.
5. `spark-app` — submits `hop_enricher.py` to the cluster, starts
   streaming.
6. `producer` and `consumer` — start producing / consuming.

The first `up` will take a few minutes (downloading the Spark image and
pulling the Spark-Kafka connector jars from Maven Central). Subsequent runs
are fast.

## How to verify the classifier is working

In PowerShell:

```powershell
docker compose logs -f producer
```

You will see lines like:

```
producer | produced category=hop1 key=DE89... dest=GB29... payment=482.17 expected_hop_n=1
producer | produced category=hop2 key=FR14... dest=NL91... payment=2118.40 expected_hop_n=2
producer | produced category=related_null  key=IT60... dest=ES12... payment=39.20  expected_hop_n=None
producer | produced category=unknown_origin key=ZZ4731... dest=DE89... payment=8312.55 expected_hop_n=None
```

In another window, watch the enriched stream:

```powershell
docker compose logs -f consumer
```

You'll see Spark-classified events:

```
consumer | topic=banking-transactions-enriched ... value={'origin_bank_account_number': 'DE89...', 'destination_bank_account_number': 'GB29...', 'payment': 482.17, 'hop_n': 1}
```

The `expected_hop_n` from the producer line and the `hop_n` from the consumer
line should match for the same `(origin, dest, payment)` tuple. If they don't,
something's wrong with the seed or the join.

You can also browse both topics side-by-side in **kafka-ui** at
<http://localhost:8080>, and see the Spark cluster + running streaming query
at the **Spark master UI** <http://localhost:8081> and the **streaming app
UI** at <http://localhost:4040>.

### What you'll see in kafka-ui

**Source topic — `banking-transactions`** (what the producer writes):

![kafka-ui showing the banking-transactions topic with 3 partitions, IBAN keys, and JSON payloads](Screenshots/banking_transactions.png)

Each row is a transaction. Note how messages from the same origin IBAN
always land on the same partition (the `Partition` column), and the `Value`
column previews the raw JSON with only `origin_bank_account_number`,
`destination_bank_account_number`, and `payment`.

**Enriched topic — `banking-transactions-enriched`** (what the Spark job writes):

![kafka-ui showing the banking-transactions-enriched topic with the same IBAN keys](Screenshots/banking_transactions_enriched.png)

Same keys, same shape, with `hop_n` appended to each payload. Comparing
timestamps in these two tabs for the same key gives you the per-message
enrichment delay — see **Observed performance (POC)** further down for what
that number looks like in practice.

## Tuning the producer mix

Edit the `environment:` block of the `producer` service in
`docker-compose.yml` (or set values in `producer/.env` if you're running the
producer directly on the host):

```yaml
MIX_HOP1: "0.4"             # dest in origin's hop1   -> hop_n=1
MIX_HOP2: "0.3"             # dest in origin's hop2   -> hop_n=2
MIX_RELATED_NULL: "0.2"     # known origin, unrelated -> hop_n=null
MIX_UNKNOWN_ORIGIN: "0.1"   # origin not in universe  -> hop_n=null
```

Weights don't have to sum to 1.0 — the producer normalizes them.

After editing, restart just the producer:

```powershell
docker compose up -d --force-recreate producer
```

## Re-seeding the account universe

The `seed-init` service writes a `.seeded` marker file in `data/` and
short-circuits on subsequent runs. To regenerate (e.g. with a different
size or seed):

```powershell
# Wipe the old data and force a fresh seed
Remove-Item -Recurse -Force .\data
docker compose run --rm seed-init `
  --num-accounts 5000 `
  --hop1-cap 20 `
  --hop2-cap 50 `
  --seed 7

docker compose up -d --force-recreate producer spark-app
```

The producer and Spark app must be restarted because they only load the
parquet at startup.

## Observed performance (POC)

The POC was run over **8 days of wall-clock** (Nov 29 → Dec 7, 2026) on a
single Windows laptop (Docker Desktop with the WSL2 backend). The point of
this section is **not** to publish benchmark numbers — the setup is
intentionally tiny — but to give the next reader an honest sense of what the
pipeline does end-to-end on a laptop, and how to recognise when it's
misbehaving.

### Test setup

| Thing | Value |
|---|---|
| Account universe | 1,000 IBANs, `HOP1_CAP=10`, `HOP2_CAP=30`, `--seed 42` |
| Topics | `banking-transactions`, `banking-transactions-enriched` — 3 partitions each, RF=1 |
| Producer rate | 5 events/sec |
| Producer mix | 40 % hop1 / 30 % hop2 / 20 % related-null / 10 % unknown-origin |
| Spark | 1 worker, 2 cores, 1 GiB executor, default `ProcessingTime` trigger |
| Host | Windows laptop, Docker Desktop (WSL2), `./checkpoints` on a Windows bind-mount |

Numbers below come from 13 manually correlated `(source, enriched)` message
pairs pulled from kafka-ui on the same `origin+dest+payment` key, subtracting
the Kafka `Timestamp` field on each side.

### End-to-end enrichment delay (Spark's own contribution)

```
min     859 ms
median  1,613 ms
mean    1,718 ms
max     2,710 ms
```

| Window | Typical delay |
|---|---|
| Nov 29 | ~1.4 s |
| Dec 6 | **0.9 – 1.1 s** (fastest; fresh JVM + low host load) |
| Dec 7 afternoon | 1.4 – 1.7 s |
| Dec 7 evening | 1.2 – 2.7 s (widest spread; before Spark restart) |
| After `docker compose restart spark-app spark-worker` | **1.0 – 1.4 s** (back in band) |

**Headline**: with the default trigger and an idle-ish laptop, `hop_enricher`
adds **≈ 1.0 – 1.6 s per event**, with occasional 2–3 s outliers when Docker
Desktop or the JVM is under memory pressure. Delay did **not** accumulate —
Nov 29 samples sit in the same band as Dec 7 samples. The POC is stable on a
laptop.

### Direct evidence from the Spark app UI (<http://localhost:4040>)

**Jobs tab** — one streaming query, running continuously:

![Spark Jobs tab showing 165.4h total uptime, 1 active job, 32,847 completed jobs, and an executor add/remove timeline](Screenshots/jobs.png)

Headline numbers from this screenshot:

- **Total Uptime: 165.4 h** (~6.9 days of continuous operation on one laptop).
- **Active Jobs: 1** — the single Structured Streaming query driving the
  pipeline.
- **Completed Jobs: 32,847** — one per micro-batch trigger. Over ~6.9 days
  that's an average of ~55 jobs/min ≈ one job every ~1.1 s, which lines up
  with the 1.0–1.6 s end-to-end delays seen above.
- The **executor add/remove timeline** at the bottom shows restart events
  (each restart drops the current executor and spins up a new one) — this is
  what the "restart only Spark" step in the drift playbook does under the
  hood, and why GC pressure is reset cleanly.

**Stages tab** — the micro-batch cadence up close:

![Spark Stages tab showing 33,877 completed stages with per-stage durations in the 77 ms – 700 ms range, 3/3 or 1/1 tasks, and ~96 KiB input](Screenshots/stages.png)

- **Completed Stages: 33,877** — most micro-batches decompose into 2–3 stages
  (Kafka source scan, join + sink write, checkpoint commit), matching
  ~32.8k jobs × ~1 stage/job on average.
- Per-stage durations cluster in the **77 ms – 700 ms** band, with task
  counts of `3/3` (parallel scan across the 3 source partitions) or `1/1`
  (serial write stages). The 3/3 pattern is why adding more topic partitions
  would increase scan parallelism linearly — see the scaling note below.
- Per-stage input of **~96 KiB** at 5 events/sec means the Kafka read is
  reading roughly 100 KB of bytes-plus-overhead per micro-batch — tiny.
  This confirms the pipeline is nowhere near a throughput ceiling at this
  rate; the delay is latency-bound (trigger + checkpoint), not
  throughput-bound.

### Where the time goes

```
spark_delay = A  wait for next micro-batch        <- usually dominant on an idle pipeline
            + B  parse + hop1/hop2 lookup         <- near-zero (broadcast join)
            + C  write to Kafka + checkpoint      <- dominant when host I/O is loaded
```

- **A — batch wait** (default `ProcessingTime` trigger ≈ 200 ms). Tightenable
  with `.trigger(processingTime="100 ms")` at the cost of more empty-batch
  overhead.
- **B — join**. Trivial by design: hop1 ≤ 10 strings, hop2 ≤ 30 strings per
  origin; with `broadcast(accounts)` it is an in-memory lookup per event.
  Spark UI consistently shows the join stage finishing in single-digit ms.
- **C — sink + checkpoint**. The two pieces that actually drift with host
  load. The Windows bind-mount for `./checkpoints` is the main culprit when
  evening delays creep upward — it is slower than a native Linux filesystem.

### Partition mismatch (not a bug — a learning)

Only 2 of 11 sampled events landed on the **same partition number** on the
enriched topic as on the source topic. That's expected:

- The producer writes to `banking-transactions` keyed by
  `origin_bank_account_number`, partitioned by **librdkafka's murmur2 hash**.
- The Spark sink writes to `banking-transactions-enriched` keyed by the same
  string, partitioned by **Spark's `HashPartitioner`** (a different hash).

**Per-key ordering is still preserved** — same `origin` → always the same
enriched partition, just not the same partition *number* as on the source.
If you need the partition numbers themselves to line up (e.g. for a stateful
downstream consumer joining on partition id), use a custom partitioner in the
Spark sink that reproduces murmur2.

### When delay drifts up — the playbook

If delay creeps toward 2.5 s+ and stays there:

1. **Check memory pressure**: `docker stats --no-stream` → look for
   `spark-app` creeping past ~1.5 GiB. That's JVM GC thrash.
2. **Free RAM** by stopping other stacks on the same Docker Desktop (not just
   this project).
3. **Restart only Spark** — this clears the JVM, re-reads the committed
   checkpoint offsets, and almost always drops delay back into the ~1 s band:
   ```powershell
   docker compose restart spark-app spark-worker
   ```
   **Do not nuke the checkpoint or Kafka** for this — you would lose the
   offset bookmark and have to replay the entire topic.
4. **Only if (3) doesn't help after ~1 hour**, reset just the Spark
   checkpoint (Kafka is still untouched):
   ```powershell
   docker compose stop spark-app
   Remove-Item -Recurse -Force .\checkpoints
   docker compose up -d spark-app
   ```
   The job will start over at `startingOffsets=latest` (per `hop_enricher.py`
   default); historical messages on the source topic are still there if you
   need them.

### What this tells us about scaling

The POC's bottleneck on a laptop is **host I/O for the checkpoint** and **JVM
memory for the driver**, not the hop lookup. That means the standard
productionising knobs — more Spark workers, more partitions, smaller
`maxOffsetsPerTrigger`, faster checkpoint storage (S3, GCS, local SSD instead
of a bind-mount) — would each attack the right thing. The hop-join logic
itself stays O(1) per event up to ~10 M accounts because the broadcast table
is tiny.

## Stop / restart cheat sheet

| What you want | Command |
| --- | --- |
| Stop everything | `docker compose down` (keeps Kafka data, seeded accounts, and checkpoints) |
| Stop and wipe everything | `.\run.ps1 -Action nuke` (= `docker compose down -v` + delete `.\data` and `.\checkpoints`) |
| Bring it back up | `docker compose up -d` (or `.\run.ps1`) |
| Stop just the producer or consumer | `docker compose stop producer` / `docker compose stop consumer` |
| Restart just Spark (clears JVM GC, keeps checkpoint) | `docker compose restart spark-app spark-worker` |
| Rebuild images after editing source code | `.\run.ps1 -Action rebuild` (or `docker compose build --no-cache && docker compose up -d`) |
| Change producer rate (e.g. 50 evt/sec) | edit `EVENTS_PER_SECOND` in the `producer` service's `environment:` block of `docker-compose.yml`, then `docker compose up -d --force-recreate producer` |
| Replay all enriched events from the start | stop consumer, change `KAFKA_GROUP_ID` in the `consumer` service's `environment:` block to a new value, bring consumer back up |
| Reset only Spark's checkpoint (Kafka untouched) | `docker compose stop spark-app; Remove-Item -Recurse -Force .\checkpoints; docker compose up -d spark-app` |

## Useful one-liners

```powershell
# Watch the streaming job's progress (rows/sec, batch durations, lag)
# in the Spark application UI
start http://localhost:4040

# Tail just the Spark driver logs (useful when debugging the streaming query)
docker compose logs -f spark-app

# Inspect a single enriched message from the CLI
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:19092 `
  --topic banking-transactions-enriched --from-beginning --max-messages 1

# List topics from inside the kafka container
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:19092 --list

# Describe a topic (partitions, leader, ISR)
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:19092 --describe --topic banking-transactions-enriched
```

## Troubleshooting

- **`KafkaError{code=_TRANSPORT}` / "broker not available"** — Docker Desktop
  went to sleep or the `kafka` container is still coming up. Check with
  `docker compose ps`; `kafka` should say `Up … (healthy)`. If it's still
  starting, give it ~20 s. If it never goes healthy, check
  `docker compose logs kafka`.
- **`FileNotFoundException: /data/accounts.parquet`** in `spark-app` logs —
  the `seed-init` service did not finish before `spark-app` started. Run
  `docker compose up -d seed-init`, wait for it to exit 0, then
  `docker compose up -d --force-recreate spark-app`.
- **`spark-app` is in a restart loop** — most common cause is a volume mount
  missing on `spark-worker`. Both `spark-app` (driver) and `spark-worker`
  (executor) must mount `./data` and `./checkpoints` — this repo's
  `docker-compose.yml` already does so; if you edit it, keep both in sync.
- **`docker pull` fails on `bitnami/spark:3.5.3`** — Bitnami removed the free
  `bitnami/*` tags from Docker Hub in late 2025. This repo uses
  `bitnamilegacy/spark:3.5.3` (the backward-compat namespace Bitnami
  republished historical tags into). If you fork and pin a different tag,
  verify it still exists on Docker Hub first.
- **Can't activate `.venv`** with a red "running scripts is disabled on this
  system" error — one-time fix per machine:
  ```powershell
  Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
  ```

## Notes for promoting this to a real cluster

What stays the same:

- `producer/producer.py` — same code, same config, just deployed to your
  workload manager (k8s Deployment, ECS service, etc.).
- `spark_app/hop_enricher.py` — same Spark job. Submit it to EMR, Databricks,
  k8s-spark-operator, etc., with `--master <real-cluster>` instead of
  `spark://spark-master:7077`. The code does not change.
- The `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`
  dependency is the same on any Spark distro.

What changes (config only):

- `KAFKA_BOOTSTRAP_SERVERS` → your managed Kafka (MSK, Confluent Cloud,
  Aiven). The code already reads it from env.
- `CHECKPOINT_LOCATION` → `s3://your-bucket/checkpoints/hop-enricher` (or
  `gs://...`, `abfss://...`). Spark Structured Streaming supports these
  natively; no code change.
- `ACCOUNTS_PARQUET` → `s3://your-bucket/accounts/...`. The seeder becomes
  a scheduled batch job (Airflow, dbt, whatever you use) that refreshes the
  graph daily/hourly from your real warehouse.
- The broadcast-join pattern stays correct up to ~10M accounts. Beyond
  that, swap the join for a stateful streaming join (Spark state store) or
  an external KV (Redis / DynamoDB) — localized change in
  `hop_enricher.py`.

What you'd add for production:

- Schema Registry + Avro/Protobuf instead of JSON.
- Exactly-once semantics across the Spark→Kafka write
  (`isolation.level=read_committed`, transactional Kafka producer in Spark).
- Metrics (`spark.metrics.namespace`) and alerting on `streamingQuery`
  progress (input/processed rows/sec, batch duration, sources lag).
- Authentication: TLS + SASL on Kafka, RBAC on Spark.

## Project layout

```
kafka_transaction_poc/
├── docker-compose.yml          # Kafka, kafka-ui, seed-init, producer/consumer,
│                               # Spark master/worker/app
├── run.ps1                     # PowerShell wrapper around docker compose
├── producer/
│   ├── Dockerfile
│   ├── producer.py             # weighted hop-mix sampler over the seeded universe
│   ├── requirements.txt
│   └── .env.example
├── consumer/
│   ├── Dockerfile
│   ├── consumer.py             # prints every event (raw or enriched topic)
│   ├── requirements.txt
│   └── .env.example
├── seed/
│   ├── Dockerfile
│   ├── generate_accounts.py    # account universe + hop1/hop2 graph builder
│   └── requirements.txt
├── spark_app/
│   ├── hop_enricher.py         # PySpark Structured Streaming job
│   └── conf/log4j2.properties
├── Screenshots/                # kafka-ui + Spark UI captures referenced in this README
├── data/                       # gitignored; populated by seed-init
├── checkpoints/                # gitignored; populated by spark-app
├── .gitignore
└── README.md
```
