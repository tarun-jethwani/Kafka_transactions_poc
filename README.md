# banking-event-stream

A small POC that streams synthetic banking transactions through Apache Kafka,
then enriches them in real time with a Spark Structured Streaming job that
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

The repo is organised in two phases:

- **Phase 1** - bare Kafka (KRaft) + kafka-ui + a Python producer/consumer.
  Run locally from PowerShell to learn Kafka basics.
- **Phase 2** - everything in Phase 1 plus an account-graph seeder, a Spark
  master + worker + streaming app, and containerized producer/consumer.
  Brought up with a single `docker compose up -d` and meant to mirror what
  the same workload would look like on a real cluster.

If you're new to the repo, start at Phase 1, then come back to Phase 2.

## Architecture

```
+-----------------+         +------------------+         +-----------------+
| producer.py     | ------> |  Kafka (KRaft)   | <------ |  consumer.py    |
| (Windows host)  |  9092   |  topic:          |  9092   |  (Windows host) |
+-----------------+         |  banking-        |         +-----------------+
                            |  transactions    |
                            +--------+---------+
                                     ^
                                     | 19092 (internal docker net)
                                     |
                            +--------+---------+
                            |  kafka-ui :8080  |
                            +------------------+
```

- **Kafka**: single broker, **KRaft mode** (no Zookeeper).
- Two listeners: `INTERNAL` (`kafka:19092`, used inside the docker network)
  and `EXTERNAL` (`localhost:9092`, used by code on your Windows host).
- A one-shot **kafka-init** container creates the `banking-transactions`
  topic with 3 partitions on first startup.
- **kafka-ui** at <http://localhost:8080> lets you browse topics, partitions,
  and message contents.

## Prerequisites

- **Docker Desktop** for Windows (with the WSL2 backend - the default). This
  alone is enough for Phase 2.
- **Python 3.10+** on Windows. Only required for the Phase 1 walkthrough below
  (running producer/consumer locally on the host).
- PowerShell.

Verify:

```powershell
docker --version
docker compose version
python --version
```

---

# Phase 1: Bare Kafka with a local Python producer/consumer

This is the original walkthrough - useful to understand what Kafka is doing
without anything else in the way. If you'd rather jump straight to the
end-to-end stack (Kafka + Spark enrichment + everything containerized), skip
to **Phase 2** further down.

## Step 1 — Recreate `kafka-init` (one-time, in your current PowerShell)

```powershell
cd C:\Users\Lenovo\Desktop\kafka_transaction_poc
docker compose rm -sf kafka-init
docker compose up -d kafka-init
docker compose logs kafka-init
```

You should see:

```
kafka-init  | Creating topic banking-transactions...
kafka-init  | Done. Existing topics:
kafka-init  | banking-transactions
```

If you see that, the topic is created with 3 partitions.
(Open <http://localhost:8080> → **Topics** to confirm visually.)

---

## Step 2 — One-time Python setup (same PowerShell window)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r producer\requirements.txt -r consumer\requirements.txt -r seed\requirements.txt
Copy-Item producer\.env.example producer\.env
Copy-Item consumer\.env.example consumer\.env
```

> If `Activate.ps1` is blocked with a red **"running scripts is disabled on
> this system"** error, run this once and try again:
>
> ```powershell
> Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
> ```

After activation your prompt should look like:

```
(.venv) PS C:\Users\Lenovo\Desktop\kafka_transaction_poc>
```

For Phase 1 you'll also want the consumer pointing at the **raw** topic (not
the enriched one). Edit `consumer\.env` and set:

```
KAFKA_TOPIC=banking-transactions
```

---

## Step 2b — Seed the account universe (one-time)

The producer reads a parquet file of accounts at startup. Generate it once:

```powershell
python seed\generate_accounts.py --out-dir .\data
```

You'll see output like `loaded 1000 accounts (avg hop1=10.0 avg hop2=30.0 ...)`.
The producer's default `.env` is already pointed at `./data/accounts.parquet`.

---

## Step 3 — Start the producer (this PowerShell window)

```powershell
python producer\producer.py
```

You should see lines streaming at ~5/sec:

```
2026-05-09 14:40:01 [INFO] producing to topic=banking-transactions broker=localhost:9092 rate=5.00 events/sec (Ctrl+C to stop)
2026-05-09 14:40:01 [INFO] produced topic=banking-transactions partition=2 offset=0 key=DE89370400440532013000
2026-05-09 14:40:01 [INFO] produced topic=banking-transactions partition=0 offset=0 key=GB29NWBK60161331926819
...
```

Leave this running.

---

## Step 4 — Start the consumer (open a **new** PowerShell window)

```powershell
cd C:\Users\Lenovo\Desktop\kafka_transaction_poc
.\.venv\Scripts\Activate.ps1
python consumer\consumer.py
```

You should see every event the producer is writing, e.g.:

```
2026-05-09 14:40:01 [INFO] consuming topic=banking-transactions broker=localhost:9092 group=banking-consumer offset_reset=earliest (Ctrl+C to stop)
2026-05-09 14:40:01 [INFO] topic=banking-transactions partition=2 offset=0 key=DE89... value={'origin_bank_account_number': 'DE89370400440532013000', 'destination_bank_account_number': 'GB29NWBK60161331926819', 'payment': 482.17}
```

Because the consumer's `auto.offset.reset=earliest`, on first start it will
replay everything already in the topic, then stay live and tail new events.

---

## Step 5 — See it in the UI

Open <http://localhost:8080>:

- **Topics → `banking-transactions`** → see partitions, message count, throughput
- Click **Messages** to browse the actual JSON payloads
- **Consumers → `banking-consumer`** → live consumer-group lag

---

## Stop / restart cheat sheet

| What you want                          | Command                                                                              |
| -------------------------------------- | ------------------------------------------------------------------------------------ |
| Stop the producer or consumer          | `Ctrl+C` in that window (it shuts down cleanly)                                      |
| Stop everything                        | `docker compose down` (keeps the data)                                               |
| Stop and wipe all messages             | `docker compose down -v`                                                             |
| Bring it back up                       | `docker compose up -d`                                                               |
| Change rate (e.g. 50 evt/sec)          | edit `producer\.env` → `EVENTS_PER_SECOND=50`, restart producer                      |
| Replay all events from start           | stop consumer, change `KAFKA_GROUP_ID` in `consumer\.env` to a new value, start consumer |

---

## Troubleshooting

If anything throws an error, paste the exact message and ask for help. The
most common one will be `KafkaError{code=_TRANSPORT}` or
**"broker not available"** — that almost always means Docker Desktop went to
sleep or the `kafka` container is restarting. Check with:

```powershell
docker compose ps
```

---

# Phase 2: Hop classifier with Spark Structured Streaming

## What it does, and why you'd build it

For each Kafka event Phase 2 answers one question:

> Is the **destination** account a known direct counterparty of the **origin**
> (`hop_n=1`), a counterparty-of-a-counterparty (`hop_n=2`), or something
> unrelated/unknown (`hop_n=null`)?

This is the core lookup behind a number of real banking workloads:

- **AML transaction monitoring** - flag "round-tripping" / layering by
  spotting funds bouncing through the same 2-hop neighbourhood.
- **Beneficiary risk tagging** - score every payment by its proximity to
  the customer's known network.
- **KYC enhanced due diligence** - alert when a customer suddenly transacts
  with someone outside their established network.

## Hop-cap sizing (what the numbers mean)

The seeded graph caps each account at `HOP1_CAP=10` direct counterparties and
`HOP2_CAP=30` second-degree counterparties. In real banks:

- Hop1 typically ranges from ~5-50 unique counterparties for a retail
  customer up to thousands for a corporate. 10 is on the low end but
  intentional - it keeps the demo tight and matches small enough to print.
- Hop2 explodes combinatorially: with hop1=10 and average out-degree=10
  the *theoretical* hop2 can reach ~100. Production caps either by
  recency-weighted top-N or by storing the graph in Neo4j/JanusGraph and
  answering queries on-demand.
- Banks rarely precompute past **2 hops** because, by hop3, most accounts
  connect to most of the universe (the small-world effect) and the signal
  collapses.

## Architecture (Phase 2)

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

## One-command bring-up

```powershell
cd C:\Users\Lenovo\Desktop\kafka_transaction_poc
docker compose up -d
```

The dependency graph in `docker-compose.yml` brings services up in this
order automatically:

1. `kafka` - waits for healthcheck.
2. `kafka-init` - creates `banking-transactions` and
   `banking-transactions-enriched`, then exits.
3. `seed-init` - generates `data/accounts.parquet` (and `accounts.csv`),
   writes a `.seeded` marker, then exits.
4. `spark-master` and `spark-worker` - cluster comes online.
5. `spark-app` - submits `hop_enricher.py` to the cluster, starts
   streaming.
6. `producer` and `consumer` - start producing / consuming.

The first `up` will take a few minutes (downloading bitnami/spark image and
the Spark-Kafka connector jars from Maven Central). Subsequent runs are fast.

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

## Tuning the producer mix

Edit the `environment:` block of the `producer` service in
`docker-compose.yml` (or set values in `producer/.env` if you're running
locally):

```yaml
MIX_HOP1: "0.4"             # dest in origin's hop1   -> hop_n=1
MIX_HOP2: "0.3"             # dest in origin's hop2   -> hop_n=2
MIX_RELATED_NULL: "0.2"     # known origin, unrelated -> hop_n=null
MIX_UNKNOWN_ORIGIN: "0.1"   # origin not in universe  -> hop_n=null
```

Weights don't have to sum to 1.0 - the producer normalizes them.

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

## Useful one-liners (Phase 2)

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

# Reset just the streaming checkpoint (forces full reprocess on next start)
docker compose stop spark-app
Remove-Item -Recurse -Force .\checkpoints
docker compose up -d spark-app
```

## Notes for promoting this to a real cluster

What stays the same:

- `producer/producer.py` - same code, same config, just deployed to your
  workload manager (k8s Deployment, ECS service, etc.).
- `spark_app/hop_enricher.py` - same Spark job. Submit it to EMR, Databricks,
  k8s-spark-operator, etc., with `--master <real-cluster>` instead of
  `spark://spark-master:7077`. The code does not change.
- The `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`
  dependency is the same on any Spark distro.

What changes (config only):

- `KAFKA_BOOTSTRAP_SERVERS` -> your managed Kafka (MSK, Confluent Cloud,
  Aiven). The code already reads it from env.
- `CHECKPOINT_LOCATION` -> `s3://your-bucket/checkpoints/hop-enricher` (or
  `gs://...`, `abfss://...`). Spark Structured Streaming supports these
  natively; no code change.
- `ACCOUNTS_PARQUET` -> `s3://your-bucket/accounts/...`. The seeder becomes
  a scheduled batch job (Airflow, dbt, whatever you use) that refreshes the
  graph daily/hourly from your real warehouse.
- The broadcast-join pattern stays correct up to ~10M accounts. Beyond
  that, swap the join for a stateful streaming join (Spark state store) or
  an external KV (Redis / DynamoDB) - localized change in
  `hop_enricher.py`.

What you'd add for production:

- Schema Registry + Avro/Protobuf instead of JSON.
- Exactly-once semantics across the Spark->Kafka write
  (`isolation.level=read_committed`, transactional Kafka producer in Spark).
- Metrics (`spark.metrics.namespace`) and alerting on `streamingQuery`
  progress (input/processed rows/sec, batch duration, sources lag).
- Authentication: TLS + SASL on Kafka, RBAC on Spark.

---

## Project layout

```
kafka_transaction_poc/
├── docker-compose.yml          # Kafka, kafka-ui, seed-init, producer/consumer,
│                               # Spark master/worker/app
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
├── data/                       # gitignored; populated by seed-init
├── checkpoints/                # gitignored; populated by spark-app
├── .gitignore
└── README.md
```
