# Cross-Border Payment Gateway & Settlement Reconciliation Engine

[![CI & Quality](https://img.shields.io/badge/CI-GitHub_Actions-2088FF?logo=github-actions&logoColor=white)](.github/workflows/ci.yml)
[![Python Version](https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![Apache Spark](https://img.shields.io/badge/engine-PySpark_4.2-E25A1C?logo=apache-spark&logoColor=white)](src/payment_recon/spark_session.py)
[![Delta Lake](https://img.shields.io/badge/storage-Delta_Lake_4.4-003366?logo=delta&logoColor=white)](https://delta.io/)
[![dbt](https://img.shields.io/badge/transform-dbt--databricks-FF694B?logo=dbt&logoColor=white)](dbt_recon/)
[![Object Storage](https://img.shields.io/badge/object_storage-MinIO_|_S3A-C72C48?logo=minio&logoColor=white)](docker-compose.yml)
[![Orchestration](https://img.shields.io/badge/orchestrator-Apache_Airflow-017CEE?logo=apache-airflow&logoColor=white)](airflow/)
[![Code Style: Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![Semantic Release](https://img.shields.io/badge/%20%20%F0%9F%93%A6%F0%9F%9A%80-semantic--release-e10079.svg)](https://github.com/python-semantic-release/python-semantic-release)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

An enterprise-grade, dual-speed **Data Lakehouse & Financial Reconciliation Engine** designed to match high-velocity, micro-batch payment gateway webhooks against daily multi-currency bank settlement mutations. Built with **PySpark**, **Delta Lake**, **dbt**, and **Apache Airflow**, adhering to a **Hybrid Dual-Environment Parity** pattern (Local MinIO TDD ↔ Databricks Unity Catalog Cloud).

---

## 1. Executive Summary & Problem Statement

In modern fintech and cross-border e-commerce platforms, payment reconciliation is vulnerable to financial leakage, operational blind spots, and ledger inconsistencies:

* **Two-Speed Data Asymmetry:** Internal systems process real-time, asynchronous webhook events (`raw_webhooks`) with nested retry attempts, out-of-order deliveries, and customer retries. Conversely, acquiring partner banks produce daily batch settlement clearing reports (`raw_bank_settlements`) after deducting merchant discount rates (MDR).
* **Multi-Currency FX Volatility:** International transactions (USD, SGD, EUR) settled in local currency (IDR) experience foreign exchange (FX) market slippage between the customer authorization timestamp and the bank settlement clearing window.
* **Complex Discrepancy Topology:** Systems must systematically detect and isolate ghost payments, zombie charges, merchant fee variance, and late-clearing bank statements without mutating financial ledgers.

This engine automates end-to-end ingestion, schema enforcement, deduplication, Dead-Letter Queue (DLQ) quarantine, and multi-currency tolerance reconciliation within a Lakehouse Medallion Architecture.

---

## 2. End-to-End Architecture

```mermaid
flowchart TD
    subgraph DataSources["1. Upstream Data Sources (Two-Speed Data)"]
        WH[" Payment Gateway Webhooks<br/>(Micro-batch JSON: Midtrans, Stripe)"]
        BS[" Bank Settlement Statements<br/>(Daily Batch CSV: BCA, Mandiri, Citi)"]
        FX[" Daily Central Bank FX Rates<br/>(Daily Batch CSV: Reference Rates)"]
    end

    subgraph Bronze["2. Bronze Tier (Raw Storage Layer)"]
        B_WH["raw/webhooks/<br/>Raw JSON Payloads"]
        B_BS["raw/settlements/<br/>Raw Bank CSV"]
        B_FX["raw/fx_rates/<br/>Raw FX CSV"]
    end

    subgraph Silver["3. Silver Tier (PySpark Structured Streaming & Delta Lake)"]
        PY_WH["bronze_to_silver_webhooks<br/>• JSON Flattening & Casting<br/>• Window Dedup & Delta MERGE"]
        PY_BS["bronze_to_silver_settlements<br/>• CSV Cleansing & Casting<br/>• Window Dedup & Delta MERGE"]
        DLQ["Quarantine Delta Tables (DLQ)<br/>• quarantine_webhooks<br/>• quarantine_settlements"]
        S_WH["workspace.payment_recon.silver_webhooks"]
        S_BS["workspace.payment_recon.silver_settlements"]
        S_FX["dbt seed: fx_rates<br/>(IDR / USD / SGD / EUR)"]
    end

    subgraph Gold["4. Gold Tier (dbt-databricks & Unity Catalog)"]
        DBT_STG["Staging Views<br/>• stg_webhooks<br/>• stg_bank_settlements"]
        DBT_INT["Intermediate & SCD Type 2<br/>• int_fx_converted<br/>• snap_transaction_status"]
        FCT_RECON["fct_reconciliation (Delta)<br/>• 6 Business Statuses<br/>• Dynamic Domestic & FX Tolerance"]
        FCT_AUDIT["fct_discrepancy_audit (Delta)<br/>• Severity & Aging Buckets<br/>• Financial Audit Hints"]
    end

    WH -->|Boto3 / Volumes| B_WH
    BS -->|Boto3 / Volumes| B_BS
    FX -->|dbt seed| S_FX

    B_WH --> PY_WH
    B_BS --> PY_BS

    PY_WH -->|Invalid| DLQ
    PY_BS -->|Invalid| DLQ
    PY_WH -->|Valid| S_WH
    PY_BS -->|Valid| S_BS

    S_WH --> DBT_STG
    S_BS --> DBT_STG
    DBT_STG --> DBT_INT
    S_FX --> DBT_INT

    DBT_INT --> FCT_RECON
    DBT_STG --> FCT_RECON
    FCT_RECON --> FCT_AUDIT
```

### Medallion Tier Responsibilities

| Tier | Format / Target | Engine | Core Responsibilities |
| :--- | :--- | :--- | :--- |
| **Bronze** | Raw JSON / CSV in Object Storage | Python / Boto3 / Databricks SDK | Immutable raw payload archive partitioned by ingestion timestamp. Zero data transformation. |
| **Silver** | Delta Lake ACID Tables | PySpark 4.2 | Nested JSON struct flattening, schema contract enforcement, Dead-Letter Queue (DLQ) segregation, windowed state deduplication. |
| **Gold** | Dimensional Star Schema Marts | dbt-core / dbt-databricks | Financial reconciliation logic, daily exchange rate conversion, dynamic tolerance verification, SCD Type 2 state tracking, discrepancy auditing. |

---

## 3. Hybrid Dual-Environment Parity (Local ↔ Cloud)

A core engineering principle of this repository is **Environment Parity**: the exact same PySpark extraction jobs and dbt models execute across both environments via a single runtime switch (`ENV_MODE`):

```text
               ┌────────────────────────────────────────────────────────┐
               │                Single Codebase (Python)                │
               │         payment_recon.config & spark_session           │
               └───────────────────────────┬────────────────────────────┘
                                           │
                 ┌─────────────────────────┴─────────────────────────┐
                 ▼                                                   ▼
     [ ENV_MODE = local ]                               [ ENV_MODE = databricks ]
┌─────────────────────────────────────┐             ┌─────────────────────────────────────┐
│ • MinIO S3 Object Storage Container │             │ • Databricks Unity Catalog Volumes  │
│ • Local PySpark + Delta Lake        │             │ • Databricks Serverless / Cluster   │
│ • Zero Cloud Cost Development / TDD │             │ • Managed Delta Tables in UC        │
│ • Isolated GitHub Actions CI Runner │             │ • Production Cloud Staging Showcase │
└─────────────────────────────────────┘             └─────────────────────────────────────┘
```

* **Local Mode (`ENV_MODE=local`):** Uses an S3A connector targeting a local MinIO container (`s3a://payment-recon/...`). Ideal for lightning-fast unit testing, offline development, and zero-cost CI/CD execution.
* **Databricks Cloud Mode (`ENV_MODE=databricks`):** Automatically maps storage paths to Databricks Unity Catalog Volumes (default: `/Volumes/workspace/payment_recon/bronze`) using native cluster Spark sessions or Databricks SDK WorkspaceClient.

---

## 4. Data Contracts & Upstream Validation Rules

### A. Fast-Path: Webhook JSON Contract (`raw_webhooks`)
Captures asynchronous micro-batch gateway events. Nested structure enforces strict constraints:

| JSON Path | Data Type | Nullable | Description & Invariant |
| :--- | :--- | :---: | :--- |
| `event_id` | String | No | Unique event payload ID (`evt_<alphanumeric>`). Used for transport deduplication. |
| `timestamp` | Timestamp (ISO8601) | No | Receipt timestamp in UTC. |
| `event.status` | String | No | Allowed: `pending`, `success`, `failed`, `cancelled`. |
| `transaction.transaction_id` | String | No | Canonical business entity key (`trx_<alphanumeric>`). |
| `transaction.amount` | Decimal(18, 2) | No | Gross transaction nominal. **Constraint:** Must be strictly positive (> 0). |
| `transaction.currency` | String (ISO 4217) | No | Source currency: `USD`, `SGD`, `EUR`, `IDR`. |
| `transaction.attempts` | Array[Struct] | Yes | Historical payment attempts before reaching final status. |
| `payment_gateway_response.status_code` | String | No | HTTP status code response (e.g. `200`, `400`). |
| `trace.trace_id` | String | No | Distributed tracing ID for end-to-end observability. |

### B. Slow-Path: Bank Settlement CSV Contract (`raw_bank_settlements`)
Represents daily clearing statements received from partner bank accounts:

| CSV Column | Target Type | Nullable | Description & Invariant |
| :--- | :--- | :---: | :--- |
| `settlement_id` | String | No | Bank settlement transaction primary key (`stl_<alphanumeric>`). |
| `transaction_id` | String | No | Foreign key linking to internal `transaction.transaction_id`. |
| `transaction_date` | Date | No | Origin transaction date according to bank records. |
| `settlement_date` | Date | No | Clearing settlement date when funds reached the corporate account. |
| `gross_amount` | Decimal(18, 2) | No | Gross amount converted into destination currency (IDR). |
| `fee_amount` | Decimal(18, 2) | No | Acquirer / MDR processing fee deducted by bank. |
| `net_settled_amount` | Decimal(18, 2) | No | Net transferred funds (`gross_amount - fee_amount`). |
| `settlement_currency` | String (ISO 4217) | No | Destination clearing currency (Standard: `IDR`). |
| `applied_fx_rate` | Decimal(12, 4) | No | Effective exchange rate applied by acquirer during liquidation. |
| `bank_name` | String | No | Partner banking institution (`BCA`, `MANDIRI`, `CITI`, etc.). |

---

## 5. Upstream Data Hygiene & Silver Processing (PySpark)

### Dead-Letter Queue (DLQ) Quarantine Policy
Malformed or invalid records are diverted to `silver.quarantine_webhooks` with a concatenated `rejection_reason` and `quarantined_at` timestamp:
1. **Malformed Structure (`MALFORMED_JSON`):** Payload fails JSON parsing (`_corrupt_record IS NOT NULL`).
2. **Missing Business Identity (`MISSING_TRANSACTION_ID`):** `transaction_id` is `NULL` or blank.
3. **Invalid Monetary Value (`INVALID_AMOUNT` / `ZERO_AMOUNT` / `MINUS_AMOUNT`):** `amount` is `NULL`, `== 0`, or `< 0`.
4. **Missing Temporal Timestamp (`MISSING_TIMESTAMP`):** Null `timestamp`.
5. **Invalid Currency (`INVALID_CURRENCY`):** `currency` is `NULL` or outside `SUPPORTED_CURRENCIES` (`IDR`, `USD`, `SGD`, `EUR`).
6. **Missing Event Identity (`INVALID_ID`):** `event_id` is `NULL` or blank.

### Idempotency, Deduplication & Delta Upsert Strategy
1. **Exact Transport Delivery Duplicates:** Discard redundant payloads sharing identical `event_id`:
   ```python
   df = df.drop_duplicates(["event_id"])
   ```
2. **State Evolution Resolution:** Multiple status events for a single `transaction_id` (e.g. `pending` → `success`) are resolved deterministically by keeping only the latest authoritative state using distributed window ranking:
   ```sql
   ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY timestamp DESC, event_id DESC)
   ```
3. **Idempotent Silver Delta Merge (`upsert_webhooks_to_silver_delta`):** Initializes the Delta table on first load or performs `MERGE INTO` on `transaction_id`, updating matched records only when `source.timestamp >= target.timestamp` so stale out-of-order batches never overwrite newer states.

---

## 6. Financial Reconciliation Logic & Classification (dbt Gold)

### Mathematical Formulation
For each successful transaction, the reconciliation model evaluates the **Expected Net Amount**:

$$\text{Expected Gross IDR} = \text{Original Amount} \times \text{Exchange Rate}$$

$$\text{Expected Net IDR} = \text{Expected Gross IDR} - \text{Contracted Fee}$$

$$\text{Variance IDR} = |\text{Expected Net IDR} - \text{Net Settled Amount}|$$

$$\text{Variance Percentage} = \frac{\text{Variance IDR}}{\text{Expected Net IDR}} \times 100$$

### Dynamic Reconciliation Tolerance
* **Domestic Transactions (`IDR` → `IDR`):**
  Tolerance threshold: **≤ 0.05%** or absolute nominal discrepancy ≤ Rp 100 (rounding allowance).
* **Cross-Border Transactions (`USD` / `SGD` / `EUR` → `IDR`):**
  Tolerance threshold: **≤ 1.0%** to accommodate intraday forex rate fluctuation (*FX Slippage*).

### Reconciliation Classification Taxonomy

| Reconciliation Status | Business Condition | Gold Destination Table |
| :--- | :--- | :--- |
| **`EXACT_MATCH`** | Present in internal & bank ledgers; `Variance IDR == 0`. | `fct_reconciliation` |
| **`MATCHED_WITHIN_THRESHOLD`** | Present in both ledgers; `Variance Percentage <= 1.0%`. | `fct_reconciliation` |
| **`AMOUNT_MISMATCH`** | Present in both ledgers, but variance **exceeds tolerance** (> 1.0%). | `fct_discrepancy_audit` |
| **`UNSETTLED_INTERNAL`** | Internal transaction `success`, but missing from bank clearing (≤ 3 days: *Late Arriving*, > 3 days: *Overdue*). | `fct_discrepancy_audit` |
| **`MISSING_IN_INTERNAL`** | Unrecognized money received at bank with unknown internal ID (*Ghost Payment*). | `fct_discrepancy_audit` |
| **`STATUS_MISMATCH`** | Internal ledger records `failed` or `cancelled`, but bank cleared funds (*Zombie Payment*). | `fct_discrepancy_audit` |

---

## 7. Repository Layout

```text
Payment-gateway-Settlement-reconciliation-engine/
├── .github/
│   └── workflows/
│       └── ci.yml                              # Automated Ruff lint/format, Java 17 Pytest, & Semantic Release
├── airflow/
│   ├── dags/
│   │   └── recon_pipelines.py                  # Daily Airflow 3 DAG (Bronze -> Silver parallel -> UC Sync -> dbt build)
│   ├── .env.example                            # Airflow Docker Compose interpolation variable template
│   ├── docker-compose.yaml                     # Airflow 3 LocalExecutor + Postgres 16 + live repo mounts
│   └── dockerfile                              # Custom Airflow 3.4.1 image (Java 21, PySpark, Delta, dbt-databricks)
├── dbt_recon/                                  # dbt-databricks Silver-to-Gold transformation project
│   ├── dbt_project.yml                         # Project paths, materializations, & seed column types
│   ├── profiles.yml.example                    # Non-secret Databricks SQL Warehouse profile template
│   ├── models/
│   │   ├── staging/                            # _sources.yml, _staging_schema.yml, stg_webhooks, stg_bank_settlements
│   │   ├── intermediate/                       # _intermediate_schema.yml, int_fx_converted
│   │   └── marts/                              # fct_reconciliation, fct_discrepancy_audit, & _marts_schema.yml (stub)
│   ├── seeds/                                  # fx_rates.csv (daily IDR/USD/SGD/EUR rates) & _seeds.yml
│   ├── snapshots/                              # snap_transaction_status.yml (SCD Type 2 timestamp strategy)
│   └── tests/                                  # Singular SQL tests (assert_non_negative_variance, assert_discrepancy_audit_completeness)
├── docs/
│   └── Data Contract & Business Rules.md       # Authoritative Bronze/Silver/Gold data contracts & SLA specifications
├── scripts/
│   └── smoke_test_ingestion.py                 # Live Bronze upload verification (MinIO S3A / Databricks Volumes)
├── src/
│   ├── data_gen/                               # Synthetic two-speed data generators with anomalies
│   │   ├── settlement_bank_csv_gen.py          # Lazy stream & batch bank settlement CSV generator
│   │   └── webhook_json_gen.py                 # Lazy stream & batch nested webhook JSON generator
│   ├── ingestion/                              # Object storage integration layer
│   │   └── storage_uploader.py                 # S3A / MinIO & Databricks Volumes uploader with retry backoff & rate limit
│   ├── payment_recon/                          # Core engine package
│   │   ├── config.py                           # Environment switch (local vs databricks) & 9-path storage resolver
│   │   └── spark_session.py                    # SparkSession factory (Delta Lake + MinIO S3A)
│   └── spark_jobs/                             # Bronze orchestration & Silver PySpark streaming jobs
│       ├── bronze_to_silver_settlements.py     # Settlement CSV cleansing, DLQ, dedup, Delta MERGE, & streaming runner
│       ├── bronze_to_silver_webhooks.py        # Webhook flattening, DLQ, dedup, Delta MERGE, & streaming runner
│       └── gen_and_ingestion_runner.py         # Daily & date-range Bronze ingestion runner with pending buffer
├── tests/                                      # Pytest test suite (automated via GitHub Actions CI)
│   ├── conftest.py                             # Session-scoped SparkSession fixture (Delta + S3A)
│   ├── test_config.py                          # Environment configuration & path resolver tests
│   ├── test_dag_integrity.py                   # Airflow 3 DAG syntax, determinism, topology, & retry integrity tests
│   ├── test_smoke_test_ingestion.py            # Smoke test orchestration assertions (spec-validated mocks)
│   ├── test_spark_session.py                   # SparkSession factory & mode validation tests
│   ├── test_generator/                         # Lazy stream, batch, and anomaly injection tests
│   ├── test_ingestion/                         # Uploader, retry backoff, and rate-limiter tests
│   └── test_spark_jobs/
│       ├── test_bronze_to_silver_settlements.py # Settlement cleansing, DLQ, dedup, MERGE, & streaming E2E tests
│       ├── test_bronze_to_silver_webhooks.py    # Webhook flattening, DLQ, dedup, MERGE, & streaming E2E tests
│       └── test_gen_and_ingestion_runner.py     # Daily/date-range runner & pending buffer tests
├── .dockerignore                               # Excludes local secrets, venv, and runtime caches from Docker builds
├── docker-compose.yml                          # Local MinIO S3-compatible storage container
├── pyproject.toml                              # uv project configuration, dependencies, and tools
└── README.md                                   # Project documentation
```

---

## 8. Software Engineering Standards

This project demonstrates production-grade software engineering practices:

* **Test-Driven Development (TDD) & Defensive Mocking:** Business rules and edge cases are verified via `pytest`, using strict `MagicMock(spec=S3Client)` / `MagicMock(spec=WorkspaceClient)` / `MagicMock(spec=SparkSession.Builder)` guards and dependency injection (`env_source`, `clock`, `sleeper`) for deterministic, isolated tests.
* **Comment-Driven Development (CDD) & DRY/YAGNI:** Transformation pipelines and lazy streaming generators (`stream_webhooks`, `stream_settlements`) follow single-responsibility design without speculative boilerplate.
* **Resilient Storage I/O:** Remote storage operations wrap transient Boto3 (`429`/`5xx`, `EndpointConnectionError`, `ConnectTimeoutError`, `ReadTimeoutError`) and Databricks SDK (`TooManyRequests`, `TemporarilyUnavailable`, `DeadlineExceeded`, etc.) failures with exponential backoff + jitter (`retry_with_backoff`) and thread-safe throttling (`rate_limit`).
* **Strict Static Typing & NumPy Docstrings:** Uses Python 3.13 type annotations, `TYPE_CHECKING` guards, `boto3-stubs[s3]`, and NumPy-style docstrings (`Parameters`, `Returns`, `Raises`, `Yields`).
* **Automated CI/CD & Semantic Release:** GitHub Actions enforces Ruff linting/formatting, Java 17 PySpark test execution, and automated semantic versioning (`python-semantic-release`).

---

## 9. Getting Started

### Prerequisites
* **Python >= 3.13** (managed via [`uv`](https://github.com/astral-sh/uv))
* **Java JDK 17** (required for local Apache Spark runtime)
* **Docker & Docker Compose** (for local MinIO S3 object storage)
* **Git**

### Installation & Environment Setup

1. **Clone the repository:**
   ```bash
   git clone https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine.git
   cd Payment-gateway-Settlement-reconciliation-engine
   ```

2. **Install dependencies via `uv`:**
   ```bash
   uv sync --all-groups
   ```

3. **Configure environment variables:**
   ```bash
   cp .env.example .env
   ```
   *For local development, `.env` contains defaults for MinIO credentials (`ENV_MODE=local`).*

4. **Start local MinIO object storage:**
   ```bash
   docker compose up -d
   ```
   * Access MinIO Web Console: [http://localhost:9001](http://localhost:9001)
   * S3 API Endpoint: `http://localhost:9000`

5. **Start Apache Airflow 3 (Docker Compose):**
   ```bash
   cp airflow/.env.example airflow/.env
   docker compose -f airflow/docker-compose.yaml up -d --build
   ```
   * Access Airflow UI: [http://localhost:8080](http://localhost:8080) (default credentials: `airflow` / `airflow`)

6. **Run dbt transformations & contract tests (Databricks SQL Warehouse):**
   ```bash
   cp dbt_recon/profiles.yml.example ~/.dbt/profiles.yml
   uv run dbt build --project-dir dbt_recon
   ```

---

## 10. Running Synthetic Data Generators & Tests

### Generate Synthetic Test Data
Generate sample webhook JSON payloads and bank settlement CSV files injected with synthetic anomalies:

```bash
# Generate synthetic webhook JSON events with 10% anomaly injection
uv run python src/data_gen/webhook_json_gen.py

# Generate synthetic bank settlement CSV records
uv run python src/data_gen/settlement_bank_csv_gen.py
```

### Run Unit Tests
Execute the automated test suite across environment configuration, synthetic generators, storage ingestion (via `spec`-validated mocks), runner orchestration, and PySpark/Delta transformations:

```bash
# Run all unit tests
uv run pytest -v

# Run fast non-Spark unit tests (including Airflow DAG integrity)
uv run pytest tests/test_config.py tests/test_dag_integrity.py tests/test_generator tests/test_ingestion tests/test_smoke_test_ingestion.py tests/test_spark_jobs/test_gen_and_ingestion_runner.py -v

# Run local PySpark & Delta Lake tests (Windows PowerShell)
$env:SPARK_LOCAL_IP="127.0.0.1"; uv run pytest tests/test_spark_jobs/test_bronze_to_silver_webhooks.py tests/test_spark_jobs/test_bronze_to_silver_settlements.py tests/test_spark_session.py -v
```

### Run Smoke Tests
Verify live storage connectivity and ingestion upload against MinIO (`local`) or Unity Catalog (`databricks`):

```bash
# Run Bronze ingestion smoke test
uv run python scripts/smoke_test_ingestion.py
```

### Code Formatting & Linting
Enforce code quality standards with Ruff:

```bash
# Check code style and linting
uv run ruff check .

# Check formatting
uv run ruff format --check .

# Auto-format codebase
uv run ruff format .
```

---

## 11. Project Roadmap & Implementation Status

- [x] **Phase 1: Architecture Blueprint & Dual-Environment Foundations**
  - [x] Define Data Contracts & Business Rules specification (`docs/Data Contract & Business Rules.md`).
  - [x] Dual-environment configuration manager (`payment_recon.config`).
  - [x] SparkSession factory with Delta Lake and MinIO S3A connector (`payment_recon.spark_session`).
  - [x] Automated CI workflow with Java 17, Ruff, and Pytest.
- [x] **Phase 2: Synthetic Data Engine & Ingestion Tier**
  - [x] Nested webhook JSON generator with lazy `yield` streaming (`stream_webhooks`) & configurable anomaly rates (`webhook_json_gen.py`).
  - [x] Bank settlement CSV generator with lazy `yield` streaming (`stream_settlements`), FX conversion, and MDR fee modeling (`settlement_bank_csv_gen.py`).
  - [x] Dual-target storage uploader (`storage_uploader.py`) for MinIO S3A and Databricks Unity Catalog Volumes with exponential backoff retry (`retry_with_backoff`) & thread-safe throttling (`rate_limit`).
  - [x] Daily & date-range Bronze ingestion runner (`gen_and_ingestion_runner.py`) with Hive-style partitioning and late-arrival pending buffer.
  - [x] Unit test suites (`test_generator/`, `test_ingestion/`, `test_smoke_test_ingestion.py`, `test_gen_and_ingestion_runner.py`) and live connectivity smoke test (`scripts/smoke_test_ingestion.py`).
- [x] **Phase 3: Upstream PySpark Bronze-to-Silver Pipeline**
  - [x] Pure PySpark JSON schema flattening & type casting (`flatten_and_cast_webhooks` in `bronze_to_silver_webhooks.py`).
  - [x] Dead-Letter Queue (DLQ) quarantine routing (`quarantine_invalid_webhooks` & `quarantine_invalid_settlements`).
  - [x] Windowed state deduplication (`deduplicate_webhooks` & `deduplicate_settlements`).
  - [x] Idempotent Silver Delta Lake upserts (`upsert_webhooks_to_silver_delta` & `upsert_settlements_to_silver_delta`).
  - [x] Structured Streaming runners (`run_webhooks_bronze_to_silver` & `run_settlements_bronze_to_silver`) with incremental checkpointing and watermarking.
  - [x] Local PySpark & Delta Lake unit/E2E tests (`test_bronze_to_silver_webhooks.py`, `test_bronze_to_silver_settlements.py`) and Databricks Cloud Silver validation.
- [x] **Phase 4: Downstream dbt Silver-to-Gold Semantic Modeling**
  - [x] Unity Catalog Managed Silver source contracts (`_sources.yml`) and FX reference seed (`seeds/fx_rates.csv`).
  - [x] Staging views and schema tests (`stg_webhooks`, `stg_bank_settlements`, `_staging_schema.yml`).
  - [x] Multi-currency conversion intermediate layer (`int_fx_converted`, `_intermediate_schema.yml`).
  - [x] SCD Type 2 status snapshot tracking (`snapshots/snap_transaction_status.yml`).
  - [x] Reconciliation fact mart (`fct_reconciliation`), discrepancy audit mart (`fct_discrepancy_audit`), and custom singular SQL tests (`assert_non_negative_variance.sql`, `assert_discrepancy_audit_completeness.sql`).
- [ ] **Phase 5: Orchestration, Idempotency & Backfill Proof (In Progress)**
  - [x] Custom Airflow 3 Docker image & Compose stack (`airflow/dockerfile`, `airflow/docker-compose.yaml`).
  - [x] Apache Airflow DAG (`airflow/dags/recon_pipelines.py`) orchestrating Generator → Parallel Silver PySpark Jobs → Unity Catalog Sync → `dbt build`.
  - [x] DAG integrity unit tests (`tests/test_dag_integrity.py`).
  - [ ] Live end-to-end Airflow UI execution & multi-run idempotent backfill proof.

---

## 12. Author & Portfolio

**Darren Jeho**
* GitHub: [@hmnty11](https://github.com/hmnty11)
* Email: [darrenjeho@gmail.com](mailto:darrenjeho@gmail.com)
* Focus: Data Engineering, Distributed Data Systems, Lakehouse Architecture (Spark / Delta / dbt / Airflow)

---

## 13. License

Distributed under the MIT License. See [LICENSE](LICENSE) for more information.
