<div align="center">

# 🛒 Commerce Pulse

### A real-time, self-healing e-commerce data platform — in one `docker compose up`

A live stream of e-commerce orders flows through **Kafka**, gets cleaned and loaded on a schedule by **Airflow**, lands in **PostgreSQL**, and is watched over by a real-time **command center** with live fraud detection and an **AI analyst you can query in plain English**.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-2.9-017CEE?logo=apacheairflow&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-WebSockets-009688?logo=fastapi&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Gemini](https://img.shields.io/badge/Google_Gemini-AI_Analyst-8E75B2?logo=googlegemini&logoColor=white)

</div>

---

## 🎯 What is this project? (the short version)

Real online stores fire off a constant stream of orders. Some arrive broken, some
arrive twice, some are fraudulent — and the systems that process them can be slow
or crash. A naïve setup loses data when that happens.

**Commerce Pulse is a small but production-shaped platform that handles all of
this gracefully.** It shows how a modern data system is built to **absorb failure,
self-heal, and stay observable** — instead of falling over. It does three things:

1. **Ingests** a live order stream reliably (nothing is ever lost, even if parts crash).
2. **Cleans & organizes** that raw data on a schedule into an analytics-ready table.
3. **Watches it in real time** — a live dashboard with fraud detection and an AI
   assistant that answers questions about your data in plain English.

> **In plain English:** it's a toy version of the "order backend" behind an online
> shop — the part that takes every purchase, files it neatly, catches suspicious
> activity as it happens, and lets you ask *"what were my top products today?"*
> and get an answer. All of it runs on your laptop with a single command.

**Why it's interesting (the engineering ideas it demonstrates):**

| Idea | What it means | How this project shows it |
|------|---------------|---------------------------|
| **Decoupling** | Producers and consumers don't depend on each other | Kafka sits between them as a buffer |
| **Resilience** | The system absorbs failures instead of losing data | Stop any part, restart it, it catches up |
| **Self-healing** | Transient errors fix themselves | Airflow auto-retries failed runs |
| **Idempotency** | Re-running work never corrupts data | Retries can't double-load or drop rows |
| **Observability** | You can *see* what's happening live | Real-time dashboard + audit logs |
| **AI-native** | Natural-language access to data | Ask questions, Gemini writes the SQL |

---

## 📚 Table of contents

- [Architecture at a glance](#-architecture-at-a-glance)
- [How it works, step by step (plain English)](#-how-it-works-step-by-step-plain-english)
- [The tech stack — and why each piece is here](#-the-tech-stack--and-why-each-piece-is-here)
- [Quick start](#-quick-start)
- [Commerce Pulse — the real-time command center](#-commerce-pulse--the-real-time-command-center)
- [Data model](#-data-model)
- [Configuration](#-configuration)
- [Project layout](#-project-layout)
- [Design decisions worth knowing](#-design-decisions-worth-knowing)
- [Possible extensions](#-possible-extensions)

---

## 🏗 Architecture at a glance

```
                    ┌──────────────┐
   fake orders ─▶   │    Kafka     │   ─▶  drains the buffer
  (producer)        │  (buffer /   │        (consumer)
   ~5/sec, some     │   KRaft mode)│            │
   bad & duplicate  └──────┬───────┘            ▼
                           │            ┌─────────────────────┐
                           │            │  raw_order_events    │  ← everything, untouched
                           │            │  (raw landing table) │    (Postgres)
                           │            └──────────┬──────────┘
                           │                       │  hourly, retried
                           │                       ▼
                           │            ┌─────────────────────┐
                           │            │  Airflow ETL DAG     │  ← validate · de-dupe · load
                           │            │  clean + dedupe      │
                           │            └──────────┬──────────┘
                           │                       ▼
                           │            ┌─────────────────────┐
                           │            │      orders          │  ← clean, analytics-ready
                           │            │  (clean table)       │    (Postgres)
                           │            └──────────┬──────────┘
                           │                       │
                           ▼                       ▼
                    ┌────────────────────────────────────────┐
                    │           Commerce Pulse                │
                    │  live feed · fraud detection · AI Q&A   │  ← real-time command center
                    │        (FastAPI + WebSockets)           │     http://localhost:8090
                    └────────────────────────────────────────┘
```

There are **two independent data paths on purpose**:
- **The pipeline** (left-to-right): land raw fast → transform on a schedule. This is
  the classic "ingest now, process later" pattern used in real data engineering.
- **Commerce Pulse** taps the *same* Kafka stream separately, so it can react in real
  time **without interfering** with the pipeline.

---

## 🔍 How it works, step by step (plain English)

1. **The producer** invents fake orders (using the `Faker` library) and drops them
   onto a Kafka "topic" about 5 per second. To make things realistic, ~10% are
   **broken** (missing fields, bad amounts) and ~10% are **duplicates** — because
   real-world data is messy.

2. **Kafka** holds those orders in a durable queue. Think of it as a conveyor belt
   that never drops a package: if the next machine is down, packages just wait.

3. **The consumer** reads orders off Kafka and writes them — *exactly as they arrived,
   good or bad* — into a `raw_order_events` table. It does **no cleaning**. Its only
   job is to never lose anything. (This is called the "landing zone".)

4. **Airflow** runs a cleaning job (`order_events_etl`) on a schedule. It reads the
   unprocessed raw rows, **throws out the broken ones**, **removes duplicates**, and
   writes one clean row per order into the `orders` table. If it fails, it **retries
   itself**. Every run is logged so you have a full audit trail.

5. **Commerce Pulse** is the control room. It reads the live Kafka stream *and* the
   clean database and gives you a dashboard: orders streaming in live, revenue ticking
   up, **fraud alerts glowing red**, and a chat box where you ask questions in English.

---

## 🧰 The tech stack — and why each piece is here

Each technology solves a specific, real problem. This isn't tech-for-tech's-sake.

| Technology | What it is (in one line) | Why it's used here |
|-----------|--------------------------|--------------------|
| **Apache Kafka** | A durable message buffer between services | Decouples producing from processing so a crash never loses orders |
| **Apache Airflow** | A scheduler for multi-step workflows (DAGs) | Runs the cleaning job hourly, retries failures, shows green/red per run |
| **PostgreSQL** | A relational (SQL) database | Stores raw + clean data; enforces uniqueness so duplicates can't survive |
| **Python** | The language everything is written in | Glue for the producer, consumer, ETL, and dashboard backend |
| **FastAPI + WebSockets** | A web framework that can *push* live updates | Powers the real-time dashboard and REST API |
| **Google Gemini** | A large language model (LLM) | Turns plain-English questions into safe SQL ("ask your data") |
| **Docker + Compose** | Packages & runs all services together | The entire 7-service stack starts with one command, identically anywhere |

> **New to these?** Kafka = a conveyor belt. Airflow = a factory foreman with a
> stopwatch. Postgres = a filing cabinet you can search. Docker = shipping the whole
> factory in a sealed box that runs the same on any machine.

---

## 🚀 Quick start

**Requirements:** [Docker Desktop](https://www.docker.com/products/docker-desktop/)
(or Docker Engine + Compose v2). That's it — you don't need Python, Kafka, or
Postgres installed locally; Docker provides everything.

```bash
# 1. Start the entire stack (first run pulls images — a few minutes)
docker compose up --build
```

Then open, while it's running:

| What | URL | Notes |
|------|-----|-------|
| 🎛️ **Commerce Pulse dashboard** | http://localhost:8090 | The live command center |
| 🌀 **Airflow UI** | http://localhost:8080 | Login `admin` / `admin` — hit ▶ to run the ETL now |
| 📖 **API docs (Swagger)** | http://localhost:8090/docs | Interactive REST API |

**Watch data flow into the database:**

```bash
docker compose exec postgres psql -U postgres -d orders_db \
  -c "select count(*) from raw_order_events; select count(*) from orders;"
```

**Run the example analytics** ([`sql/analytics.sql`](sql/analytics.sql) — revenue by
hour, top products, top customers, etc.):

```bash
docker compose exec postgres psql -U postgres -d orders_db -f /dev/stdin < sql/analytics.sql
```

**Stop everything** (and wipe the database volume):

```bash
docker compose down -v
```

> 💡 **On Windows / PowerShell**, replace the `< file.sql` redirect with:
> `Get-Content sql/analytics.sql | docker compose exec -T postgres psql -U postgres -d orders_db`

---

## 🎛️ Commerce Pulse — the real-time command center

Open **http://localhost:8090** while the stack runs. It's a single self-contained
web page (no external dependencies) that turns the raw pipeline into a *product*:

- **⚡ Live order feed.** Orders appear the instant they hit Kafka — *pushed* over
  WebSockets, not polled. KPIs and an orders/sec gauge tick in real time.
- **🛡️ Real-time fraud & anomaly detection.** Every order is scored *before* it even
  reaches the warehouse, using explainable rules:
  - **Velocity** — one user placing many orders in seconds (bot/abuse)
  - **High-value outliers** — amounts far above the running average (z-score) or an absolute ceiling
  - **Duplicate deliveries** and **malformed** payloads

  Flagged orders glow red with a **risk score** and a human-readable reason. Click
  **⚠ Simulate attack** to inject a burst of orders from one user and watch the
  detector escalate them from *suspicious* → *fraud* live.
- **🤖 Ask your data (AI analyst).** Type a question like *"top 5 products by
  revenue"* or *"which customer spent the most?"*. **Gemini** turns it into a single
  read-only `SELECT`, which runs under strict **guardrails** (SELECT-only, read-only
  transaction, statement timeout, row cap), then Gemini phrases the answer. The
  generated SQL is shown for transparency.

> 📸 *Add a screenshot of the dashboard here once you take one — it makes the GitHub
> page pop. Drop it in a `docs/` folder and reference it as `![Dashboard](docs/dashboard.png)`.*

### Enabling the AI analyst (optional)

Everything else works without it. To enable the "ask your data" panel, get a **free**
API key at [aistudio.google.com/apikey](https://aistudio.google.com/apikey) and add it
to [`.env`](.env):

```bash
GEMINI_API_KEY=your_key_here
GEMINI_MODEL=gemini-flash-lite-latest   # free-tier friendly, low token use
```

Then `docker compose up -d pulse`. Without a key, the AI box simply shows
"set GEMINI_API_KEY to enable" and the rest of the dashboard is unaffected.

### REST API

Powers the dashboard and is browsable at http://localhost:8090/docs:
`/api/summary` · `/api/revenue-by-hour` · `/api/top-products` · `/api/top-customers`
· `/api/etl-runs` · `POST /api/ask`

**Why Pulse is safe to run:** it reads the warehouse **read-only** and taps Kafka with
its **own consumer group**, so it can't disturb the pipeline's offsets or the ETL. Add
or remove it freely.

---

## 🗄 Data model

Two tables, two clearly separated jobs:

- **`raw_order_events`** — append-only landing zone. *Exactly* what came off Kafka,
  including malformed and duplicate rows, plus the Kafka `(topic, partition, offset)`
  coordinate. Unique on that coordinate, so a replay can never create duplicate rows.
- **`orders`** — one clean, validated, de-duplicated row per order. `order_id` is the
  **primary key** — the last line of defence against duplicates.
- **`etl_run_log`** — an audit row per Airflow run (rows scanned, loaded, dropped,
  de-duplicated).

Schema lives in [`postgres/init.sql`](postgres/init.sql).

---

## ⚙️ Configuration

Everything is driven by [`.env`](.env):

| Setting | Default | What it does |
|---------|---------|--------------|
| `EVENTS_PER_SECOND` | `5` | How fast the producer emits orders — crank it up to stress-test |
| `MALFORMED_RATE` | `0.10` | Fraction of broken events — set to `0` for a perfectly clean stream |
| `DUPLICATE_RATE` | `0.10` | Fraction of duplicate deliveries |
| `POSTGRES_HOST_PORT` | `5440` | Host port for Postgres (change if it clashes) |
| `PULSE_HOST_PORT` | `8090` | Host port for the dashboard |
| `GEMINI_API_KEY` | *(blank)* | Enables the AI analyst |

---

## 📁 Project layout

```
Commerce-Pulse/
├── docker-compose.yml        # the whole stack, one file
├── .env                      # tunables (rates, ports, credentials)
├── producer/                 # fake order-event stream  ─▶ Kafka
│   ├── producer.py
│   ├── requirements.txt
│   └── Dockerfile
├── consumer/                 # Kafka ─▶ raw landing table
│   ├── consumer.py
│   ├── requirements.txt
│   └── Dockerfile
├── pulse/                    # real-time command center (live feed + fraud + AI)
│   ├── main.py               # FastAPI: WebSocket + REST + serves the dashboard
│   ├── stream.py             # Kafka live-tail consumer + WebSocket hub
│   ├── fraud.py              # explainable real-time fraud/anomaly scoring
│   ├── ai.py                 # Gemini natural-language ─▶ safe SQL analyst
│   ├── db.py                 # read-only warehouse queries + SQL guardrails
│   ├── simulate.py           # "simulate attack" fraud-burst generator
│   ├── static/index.html     # self-contained command-center dashboard
│   ├── requirements.txt
│   └── Dockerfile
├── airflow/
│   └── dags/
│       └── order_events_etl.py   # clean + de-dupe + load DAG
├── postgres/
│   └── init.sql              # schema for orders_db + Airflow metadata db
└── sql/
    └── analytics.sql         # example queries against the clean data
```

---

## 🧠 Design decisions worth knowing

These are the details that make it *production-shaped* rather than a toy:

- **Idempotency.** The consumer's insert is unique on the Kafka coordinate, and the
  ETL marks raw rows processed *inside the same transaction* as the load
  (`ON CONFLICT DO NOTHING`). A retried or replayed run can neither double-load nor
  drop data.
- **Backpressure is free.** `docker compose stop consumer`, let events pile up in
  Kafka, start it again — it resumes from its committed offset and catches up. That's
  the buffer doing its job.
- **De-duplication happens twice, on purpose.** Within a batch (keep the latest
  timestamp per `order_id`) *and* across batches (the `orders` primary key). Both are
  visible in the `etl_run_log` counts.
- **Fraud is scored on the stream, not after the fact** — flags appear *before* the
  order is even in the database.
- **The AI runs under guardrails** — SELECT-only, read-only, timed out, row-capped —
  so a bad question can never harm the warehouse.
- **KRaft, not Zookeeper.** One fewer moving part than most Kafka tutorials.

---

## 🌱 Possible extensions

Natural next steps if you want to grow it:

- **CI/CD** (GitHub Actions / GitLab) to lint, test, and build on every push
- **Prometheus + Grafana** for proper metrics and alerting
- **Redis** to cache hot dashboard queries
- **Kubernetes** manifests to deploy beyond a single laptop
- A second event stream (returns / clicks) and star-schema modeling

---

## 📝 Notes

This is a local, self-contained project meant to be run on a laptop. Credentials are
defaults (`postgres`/`postgres`, `admin`/`admin`) and everything runs single-node with
replication factor 1 — perfect for learning and demos, not hardened for production.
Faker-generated data stands in for real order traffic, which is the standard approach
for a project like this.
