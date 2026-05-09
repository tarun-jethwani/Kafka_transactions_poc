# banking-event-stream

A small POC that streams synthetic banking transactions through Apache Kafka.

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

- **Docker Desktop** for Windows (with the WSL2 backend - the default).
- **Python 3.10+** on Windows.
- PowerShell.

Verify:

```powershell
docker --version
docker compose version
python --version
```

---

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
pip install -r producer\requirements.txt -r consumer\requirements.txt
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

## Project layout

```
kafka_transaction_poc/
├── docker-compose.yml      # Kafka (KRaft) + kafka-init + kafka-ui
├── producer/
│   ├── producer.py         # generates synthetic banking transactions
│   ├── requirements.txt
│   └── .env.example
├── consumer/
│   ├── consumer.py         # prints every event for verification
│   ├── requirements.txt
│   └── .env.example
├── .gitignore
└── README.md
```
