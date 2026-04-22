---
name: PulseModa Analytics Pipeline
overview: "Hardware-aware, Zalando-style streaming pipeline on an 8GB Intel Mac: OTTO clickstream replay into Kafka, PySpark enrichment with REES46 metadata, dual-write to PostgreSQL + S3/Parquet, Grafana KPIs, Great Expectations gates, Airflow (Astro), dbt Gold layer, Terraform GDPR buckets in eu-west-1, and CI/CD. Raw data stays out of Git; replay-based development (not synthetic Faker) with explicit running-order rules to avoid Spark+Kafka+Airflow thermal contention."
todos:
  - id: bootstrap-repo-structure
    content: Bootstrap -- Create pulsemoda/ tree (ingestion, spark, dbt, airflow, great_expectations, terraform, grafana, docs), git init, .gitignore (data/), empty README commit.
    status: pending
  - id: data-otto-rees46
    content: Data acquisition -- Kaggle OTTO (train.jsonl only), Python 1% line sample to data/otto_sample.jsonl; REES46 one-month CSV to data/raw/; document commands, never commit data/.
    status: pending
  - id: phase-1-replay
    content: Phase 1 -- ingestion/replay_producer.py (flat JSON, REPLAY_SPEED, pii_classification); README section on replay vs fake data and producer-side flattening.
    status: pending
  - id: phase-2-kafka
    content: Phase 2 -- docker-compose (Zookeeper, Kafka 512MB+heap limits, Kafka UI); topics raw-clickstream-events, enriched-events, pipeline-dlq; screenshot docs/screenshots/.
    status: pending
  - id: phase-3-spark
    content: Phase 3 -- spark/streaming_job.py (broadcast REES46, explicit schema, foreachBatch to JDBC + Parquet/MinIO, hardware tuning); stop producer while building.
    status: pending
  - id: phase-4-pg-grafana
    content: Phase 4 -- postgres+grafana compose (memory limits), init.sql, scheduled Python for cart_abandonment_sessions, four Grafana panels including pipeline health.
    status: pending
  - id: phase-5-ge
    content: Phase 5 -- Great Expectations Bronze (JSONL) and Silver (PostgreSQL); integrate with Spark batch callback; commit docs/great_expectations HTML.
    status: pending
  - id: phase-6-airflow
    content: Phase 6 -- Astro local (astro dev start); DAGs pipeline_orchestrator, dbt_transformation, gdpr_erasure; never run Airflow concurrent with Spark.
    status: pending
  - id: phase-7-terraform
    content: Phase 7 -- terraform/main.tf S3 Bronze/Silver/Gold eu-west-1, GDPR tags, lifecycle, SSE-S3, IAM policies, public access block.
    status: pending
  - id: phase-8-cicd
    content: Phase 8 -- GitHub Actions PR (dbt compile + dbt test --select tag:ci) and main (full GE Bronze); README Data Quality Gates + latency benchmarks.
    status: pending
isProject: false
---

# Pu Restructured Build Plan (Hardware-Aware)

This plan replaces the earlier GhostCart-style stack (Faker, ClickHouse-in-Docker, monolithic compose) with a **PulseModa** layout optimized for an **8GB Intel Mac**: conservative container memory, **no long-running Kafka + Spark together** without care, and **sequential local runtime** documented explicitly.

---

## Industry-Style Stage Map


| Stage                            | What happens                                                             | Primary tools in this project                        |
| -------------------------------- | ------------------------------------------------------------------------ | ---------------------------------------------------- |
| **Extract / Source**             | Acquire OTTO + REES46 samples; land raw files under `data/` (gitignored) | Kaggle CLI, Python sampling script                   |
| **Load / Ingest**                | Replay historical sessions to Kafka as if live (time-compressed)         | `ingestion/replay_producer.py`, Kafka                |
| **Transform (streaming)**        | Parse, enrich, join to product metadata; dual-write hot + cold           | PySpark Structured Streaming, REES46 broadcast join  |
| **Transform (batch / semantic)** | Medallion-style aggregates on Parquet in object storage                  | dbt (Gold funnel + abandonment marts)                |
| **Serve**                        | Operational SQL + Grafana dashboards                                     | PostgreSQL, Grafana                                  |
| **Orchestrate**                  | Schedule gates, replay windows, dbt, GDPR jobs                           | Apache Airflow via Astro CLI                         |
| **Quality**                      | Contract tests Bronze (file) + Silver (DB)                               | Great Expectations                                   |
| **Governance / Platform**        | GDPR tagging, erasure DAG, S3 policies + residency                       | Producer fields, `gdpr_erasure` DAG, Terraform (AWS) |
| **CI/CD**                        | Fast PR checks + merge gate on data contract                             | GitHub Actions                                       |


---

## Bootstrap (Day 1) -- Repository and Layout

**Goal:** Signal professional workflow from commit one: structure before code, no raw data in Git.

### Folder structure (repo root)

```
Ghostcart-Analytics/
  ingestion/
    replay_producer.py
  spark/
    streaming_job.py
  dbt/
    (dbt_project.yml, models/, macros/, tests/, profiles template)
  airflow/
    dags/
      pipeline_orchestrator_dag.py
      dbt_transformation_dag.py
      gdpr_erasure_dag.py
  great_expectations/
    (GE project after init)
  terraform/
    main.tf
  grafana/
    provisioning/          # optional: datasources, dashboards as code
  docs/
    screenshots/           # Kafka UI screenshot(s) for README
    DATA_DICTIONARY.md
    RUNBOOK.md
data/                     # at repo root, sibling to pulsemoda/ OR under pulsemoda/ -- pick one tree; recommend repo-root data/ for clarity
  raw/
  otto_sample.jsonl
.gitignore                 # must include data/
README.md                  # initially empty; first commit
```

**Actions:** `git init`, add `.gitignore` (at minimum `data/`, Python caches, `.env`), **commit an empty `README.md`**, then iterate in subsequent commits.

---

## Data Acquisition (Before Phase 1)

**Goal:** Real statistical patterns without downloading the full ~20GB OTTO corpus.

1. **OTTO (Kaggle):** `kaggle competitions download -c otto-recommender-system` -- use only `train.jsonl` from the archive.
2. **Sampling script** (repo script, e.g. `pulsemoda/ingestion/sample_otto.py` or `scripts/sample_otto.py`): read line-by-line, write **every 100th session** to `data/otto_sample.jsonl`. Target: **~130,000 sessions** and **~2 million events** (fits in memory for dev).
3. **REES46:** Dataset `mkechinov/ecommerce-behavior-data-from-multi-category-store` -- take **one month** CSV (~67MB). Store under `data/raw/`.
4. **Never commit** `data/`; document download and sampling steps in README.

---

## Architecture (Conceptual)

```mermaid
flowchart LR
  subgraph extract [Extract]
    OTTO["OTTO sample\nJSONL"]
    REES46["REES46 CSV\nproduct metadata"]
  end

  subgraph ingest [Ingest]
    Replay["Replay producer\nREPLAY_SPEED"]
    Kafka["Kafka topics"]
  end

  subgraph transform [Transform Streaming]
    Spark["PySpark streaming\nbroadcast join"]
    PG["PostgreSQL\nenriched_events"]
    S3["S3 or MinIO\nParquet partitions"]
  end

  subgraph batch [Transform Batch]
    dbt["dbt Gold layer"]
  end

  subgraph serve [Serve]
    Grafana["Grafana"]
  end

  subgraph quality [Quality]
    GEB["GE Bronze\nraw JSONL"]
    GES["GE Silver\nPostgreSQL"]
  end

  subgraph orchestrate [Orchestrate]
    Airflow["Airflow\nAstro CLI"]
  end

  OTTO --> Replay --> Kafka --> Spark
  REES46 --> Spark
  Spark --> PG
  Spark --> S3
  S3 --> dbt
  PG --> Grafana
  dbt --> Grafana
  GEB --> Replay
  Spark --> GES
  Airflow --> GEB
  Airflow --> Replay
  Airflow --> Spark
  Airflow --> dbt
```



**Dual-write pattern:** Spark `foreachBatch` writes **real-time queryable** rows to **PostgreSQL** (`enriched_events`) and **cold-path** **Parquet** to **S3-compatible** storage (MinIO locally), partitioned by `event_date` / `event_hour`. Document this as the hot/cold core.

**Production note in README:** Local Kafka uses **1 partition, RF=1**; production would document **~12 partitions, RF=3** (and separate brokers).

---

## PHASE 1 -- The Replay Engine (Day 2, ~3 hours)

**Goal:** Production-style **historical log replay** (not synthetic generation). Document this design decision prominently in the README.

### Deliverable: `pulsemoda/ingestion/replay_producer.py`

- Open `data/otto_sample.jsonl`, iterate **sessions in order**; for each event in a session, publish one message to `**raw-clickstream-events`**.
- `**REPLAY_SPEED`** (environment variable): e.g. `REPLAY_SPEED=60` means **one hour of original time compresses to one minute** of wall clock -- preserves burstiness, session clustering, and time-of-day structure from real OTTO behavior.
- **Flatten at publish** to a **flat JSON object** (not nested OTTO):
  - `session_id`, `aid` (product id), `ts` (original Unix ms), `event_type` mapped to **clicks / carts / orders** (or your normalized enum aligned with OTTO),
  - `ingested_at`: **current** system time as ISO-8601 string.
- **Design note for README:** Keep Kafka payloads simple; **enrichment belongs downstream in Spark** (Zalando-style separation of ingestion vs transformation).
- **GDPR / privacy tagging:** Add `**pii_classification`** on every message at publish time. For OTTO: `session_id` → `**PSEUDONYMOUS`**; all other fields → `**NON_PII**`. One-liner at producer; establishes audit trail from the ingestion boundary (relevant for German employers).

---

## PHASE 2 -- Kafka Setup (Day 2, ~1 hour)

**Goal:** Minimal footprint -- **only** Zookeeper, Kafka broker, and **Kafka UI** (Redpanda Console or Kafdrop). **Do not** add Spark, PostgreSQL, or Grafana in this compose file yet.

### `docker-compose.yml` (Phase 1--2)

- `**mem_limit: 512m`** on the Kafka broker container.
- `**KAFKA_HEAP_OPTS: "-Xmx256m -Xms256m"`** (conservative; reduces thermal load on the Mac).
- Create topics (single partition, single replica for local):

  | Topic                    | Purpose                                                                                          |
  | ------------------------ | ------------------------------------------------------------------------------------------------ |
  | `raw-clickstream-events` | Main OTTO replay stream                                                                          |
  | `enriched-events`        | Reserved for Spark output if you also mirror to Kafka (optional; plan allows topic for symmetry) |
  | `pipeline-dlq`           | Malformed / rejected events                                                                      |

- Run replay producer, open Kafka UI, **confirm message flow**, **screenshot** → `pulsemoda/docs/screenshots/` → embed in README.

---

## PHASE 3 -- Spark Structured Streaming and Enrichment (Days 3--4, ~6 hours)

**Goal:** Heaviest phase -- **avoid running replay + Spark continuously** while developing; stop producer when building; bring Kafka back for integration tests only.

### Deliverable: `pulsemoda/spark/streaming_job.py`

**Part 1 -- Static REES46 dimension**

- Load REES46 month CSV as a **static DataFrame** at startup: at least `product_id`, `category_code`, `brand`, `price`.
- `**.cache()`** after load.
- Use `**broadcast()`** hint on join -- REES46 ~67MB fits driver memory; **avoids shuffle** on constrained hardware.
- **Comment in code:** *"Broadcast join used: REES46 metadata is ~67MB, fits in driver memory, avoids shuffle on constrained hardware."*

**Part 2 -- Kafka source**

- `spark.readStream` from Kafka; parse JSON with `**from_json` + explicit `StructType`**.
- **Never** use schema inference in streaming (extra scan).

**Part 3 -- Join**

- Join stream to broadcast REES46 on product ID. **Fallback** when OTTO `aid` not in REES46: `category_code="unknown"`, `brand="unknown"`, `price=0.0`. Document: in production you would use a catalog service; **fallback pattern** still matters for interviews.

**Part 4 -- Sinks (`foreachBatch`)**

- **Sink A:** JDBC to **PostgreSQL**, table `**enriched_events`** (single table for the enriched stream).
- **Sink B:** **Parquet** to **S3 or local MinIO**, partitioned by `**event_date`** and `**event_hour`**.

This **dual-write** is the hot (queryable DB) + cold (object storage for dbt) pattern in one job.

### Spark tuning (document under README **"Hardware-Aware Configuration"**)

- `spark.executor.memory` = `1g`, `spark.driver.memory` = `1g`.
- Kafka source: `**maxOffsetsPerTrigger = 10000`** to cap micro-batch size and avoid OOM when catching up ~2M events.

---

## PHASE 4 -- PostgreSQL and Grafana (Day 4, ~2 hours)

**Goal:** Add **PostgreSQL** and **Grafana** to compose. **Spark and Kafka typically run on the host** (or selectively in Docker) per your runbook -- compose here is **postgres + grafana** with tight limits: **PostgreSQL ~256MB**, **Grafana ~128MB**.

### `init.sql` (four tables)

1. `**enriched_events`** -- landing table for Spark JDBC writes.
2. `**cart_abandonment_sessions`** -- **business core**: populated by a **scheduled Python job** (e.g. `schedule` library, every **60 seconds**). Definition: session has **at least one `carts` event** and **no `orders` event within 30 minutes** after last relevant cart signal (specify exact rule in SQL to match OTTO event ordering). One row per abandoned session; **estimated cart value** = sum of `price` for cart-line items as defined in your query.
3. `**pipeline_health`** -- one row per Spark micro-batch: row count, processing time, **last GE Silver pass/fail**.
4. `**funnel_metrics`** -- hourly aggregates: view / cart / order rates (feeds OTTO **~40:4:1** style ratio narrative).

### Grafana (four panels)

1. **Big number:** total **cart abandonment value** in the last hour (red, headline KPI).
2. **Time series:** events per minute by **clicks / carts / orders**.
3. **Bar chart:** top **5 categories** by abandoned cart value.
4. **Pipeline health:** Spark micro-batch latency + **Great Expectations** status (differentiator vs toy projects).

---

## PHASE 5 -- Great Expectations (Day 5, ~3 hours)

**Goal:** Two checkpoints, documented in README **Data Quality Gates**.

### Bronze checkpoint (before replay starts)

- Run against **raw JSONL sample** (before producer).
- Expectations (examples aligned with your spec):
  - `session_id` never null.
  - `ts` within OTTO **Aug--Sep 2022** window.
  - `event_type` only allowed values (three-way mapping).
  - Row count within **~10%** of expected **~2M** events.
- **If Bronze fails, producer must not start** -- Airflow encodes this dependency later.

### Silver checkpoint (after each Spark micro-batch)

- Run against `**enriched_events`** in PostgreSQL (trigger from `**foreachBatch`** callback or immediate post-batch step).
  - Enrichment **join success rate** > **90%**.
  - **No** `carts` or `orders` with null/zero price after enrichment (per your business rule).
  - `**ingested_at`** within **5 minutes** of `ts` (catches clock skew / bad `REPLAY_SPEED`).

### Docs

- `great_expectations docs build` -- commit generated `**pulsemoda/docs/great_expectations/`** (or project-relative path you choose) so GitHub hosts **linkable Data Docs** for CV.

---

## PHASE 6 -- Airflow DAGs (Day 6, ~3 hours)

**Goal:** **Astro CLI** (`astro dev start`) -- industry-standard local Airflow. **Do not run Airflow and Spark at the same time** on the Mac (4GB effective cap; OrbStack may kill containers).

### DAG 1: `pipeline_orchestrator_dag.py`

- Schedule: e.g. hourly.
- Flow: run **Bronze GE** → start **replay producer** for a bounded window (e.g. one hour of original time at configured `REPLAY_SPEED`) → wait for Spark processing → run **Silver GE**.

### DAG 2: `dbt_transformation_dag.py`

- Schedule: every **6 hours**.
- `dbt run` + `dbt test` against **Gold** models on **S3/Parquet** (adapter choice: Athena, DuckDB on parquet paths, or similar -- lock in one in implementation).

### DAG 3: `gdpr_erasure_dag.py`

- **Manual trigger** with `**session_id`** param.
- Deletes rows for that session from **PostgreSQL**, removes corresponding **Parquet** objects/partitions from S3/MinIO, appends to `**erasure_audit_log`** (timestamp, operator ID).
- Short DAG (~40 lines) -- strong story for **GDPR Article 17** and German market interviews.

---

## PHASE 7 -- Terraform and GDPR S3 Buckets (Day 7, ~2 hours)

**Goal:** `**terraform/main.tf`** provisioning **three AWS S3 buckets** in `**eu-west-1`** (document **GDPR data residency** in README).


| Bucket role | Tag example                              | Lifecycle                |
| ----------- | ---------------------------------------- | ------------------------ |
| Bronze      | `gdpr-classification=raw`                | delete after **30 days** |
| Silver      | `gdpr-classification=pseudonymous`       | **365** days             |
| Gold        | `gdpr-classification=aggregated-non-pii` | no expiry                |


- **SSE-S3** on all buckets; **block public access**.
- **Bucket policy:** IAM role may write Bronze/Silver; Gold may be read-only for Grafana/Athena-style consumption -- as specified in your plan (tighten in code comments).

---

## PHASE 8 -- GitHub Actions CI/CD (Day 8, ~1 hour)

### Workflow A -- on **pull request**

- Install dbt, run `**dbt compile`** and `**dbt test --select tag:ci`** (fast subset).
- Optional: post results as **PR comment** (if implemented).

### Workflow B -- on **merge to `main`**

- Run **full Great Expectations Bronze checkpoint** against the **committed sample** (or CI-downloaded artifact) to ensure **data contract** has not drifted.

---

## README Requirements (Recruiter-Facing)

1. **Architecture diagram** (Mermaid or exported image).
2. **"Why replay, not Faker"** -- explicit engineering rationale.
3. **Producer flattening + GDPR field** at ingestion.
4. **Hardware-Aware Configuration** -- Kafka heap, Spark memory, `maxOffsetsPerTrigger`, compose limits.
5. **Data Quality Gates** -- table: Bronze vs Silver expectations, where they run, blocking behavior.
6. **Pipeline latency benchmarks** -- measured p50/p95 end-to-end where applicable (replay → Kafka → Spark → PostgreSQL); fill with real numbers after profiling.
7. **Operational runbook pointer** -- `docs/RUNBOOK.md`.
8. **Kafka UI screenshot** from `docs/screenshots/`.

---

## Running Order on Your Mac (Every Session)

**Mandatory sequence** to avoid thermal throttle and OOM:

1. `docker compose up` **zookeeper kafka kafka-ui** -- wait **~30s**.
2. `docker compose up` **postgres grafana** (when Phase 4 exists).
3. Terminal A: `python pulsemoda/ingestion/replay_producer.py` (or module path you standardize).
4. Terminal B: `spark-submit pulsemoda/spark/streaming_job.py` (with correct master/packages).
5. Open **Grafana** at `localhost:3000`.
6. **Airflow:** stop Spark first, then `**astro dev start`** -- **never** Airflow + Spark concurrently on this machine.

---

## Build Order and Dependencies

1. Bootstrap + `.gitignore` + empty README commit.
2. Data download + sampling (local only).
3. Phase 1 replay producer + Phase 2 Kafka (minimal compose).
4. Phase 3 Spark job (develop with producer stopped when needed).
5. Phase 4 PostgreSQL + Grafana + abandonment SQL + scheduler script.
6. Phase 5 GE Bronze + Silver + docs commit.
7. Phase 6 Airflow DAGs via Astro (respect non-concurrency with Spark).
8. Phase 7 Terraform (AWS; can apply against real account or document `terraform plan` only for portfolio).
9. Phase 8 CI workflows.
10. README polish with benchmarks and screenshots.

---

## Deferred / Out of Scope vs Original GhostCart Plan

- **No** Faker-based event generator as primary source.
- **No** ClickHouse-in-Docker on this Mac path (PostgreSQL chosen for local OLTP-style serving).
- **No** Schema Registry + Avro in Phase 1--2 (flat JSON for simplicity; can add later).
- **Streamlit** removed from core path in favor of **Grafana** per revised spec.
- **Delta Lake** optional follow-up on Parquet; dbt reads Parquet/S3 layout you standardize.

---

## Optional Later Enhancements

- MinIO service in compose **only when** testing S3 writes locally (keep off by default if memory tight).
- Anomalo-style external monitoring mentioned as **future** in README (Zalando reference) without blocking MVP.

