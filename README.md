# Data Framework Lakehouse

A production-ready **Medallion Lakehouse** framework built on **Python + Snowflake + dbt**.

Ingests structured and semi-structured files from AWS S3, applies configurable data quality rules, and loads data through Bronze → Silver → Gold layers.

---

## Architecture

```
S3 Source File
      │
      ▼
┌─────────────────────────────────────────────┐
│  INGESTION (Python)                          │
│  S3Reader   →   FileParser                  │
│  Format detection · Schema inference        │
│  Quarantine rule suggestions                │
└──────────────────┬──────────────────────────┘
                   │  raw DataFrame
                   ▼
┌─────────────────────────────────────────────┐
│  BRONZE LAYER (Python → Snowflake)           │
│  BronzeTableManager  — auto DDL              │
│  QuarantineEngine    — split good / bad      │
│  BronzeLoader        — write_pandas bulk     │
│                                              │
│  LAKEHOUSE_DB.BRONZE.RAW_<ENTITY>            │
│  LAKEHOUSE_DB.BRONZE.QUARANTINE              │
└──────────────────┬──────────────────────────┘
                   │  entity-targeted dbt run
                   ▼
┌─────────────────────────────────────────────┐
│  SILVER LAYER (Python DDL + dbt SQL)         │
│  EntityResolver    — detect entities         │
│  SilverSchemaManager — CREATE / ALTER        │
│  SilverLoader      — dbt run per entity      │
│                                              │
│  LAKEHOUSE_DB.SILVER.PLAN                    │
│  LAKEHOUSE_DB.SILVER.PLAN_SPONSOR            │
│  LAKEHOUSE_DB.SILVER.ASSET                   │
└──────────────────┬──────────────────────────┘
                   │  dbt Gold models
                   ▼
┌─────────────────────────────────────────────┐
│  GOLD LAYER (dbt SQL)                        │
│  GoldTrigger — model resolution + dbt run   │
│                                              │
│  LAKEHOUSE_DB.GOLD.DIM_PLAN                  │
│  LAKEHOUSE_DB.GOLD.DIM_PLAN_SPONSOR          │
│  LAKEHOUSE_DB.GOLD.DIM_ASSET                 │
│  LAKEHOUSE_DB.GOLD.FACT_PLAN_PERFORMANCE     │
└─────────────────────────────────────────────┘
```

### Mapping-table-driven design

All column transformations are driven by config, not hardcode:

| Config table | Purpose |
|---|---|
| `CONFIG.ENTITY_REGISTRY` | Maps entity names to Silver tables + detection keywords |
| `CONFIG.BRONZE_TO_SILVER_MAPPING` | Column-level Bronze → Silver transforms |
| `CONFIG.SILVER_TO_GOLD_MAPPING` | Column-level Silver → Gold aggregations |
| `CONFIG.QUARANTINE_RULES` | Configurable data quality rules |

Config is loaded from Snowflake at runtime. Local YAML files (`config/`) serve as bootstrap and fallback.

---

## Project Structure

```
data-framework-lakehouse/
├── config/
│   ├── entity_registry.yaml          # Known entities + detection keywords
│   ├── quarantine_rules.yaml         # Configurable DQ rules
│   ├── snowflake_config.yaml         # Connection config references
│   └── mapping_tables/
│       ├── bronze_to_silver.yaml     # Column mappings Bronze → Silver
│       └── silver_to_gold.yaml       # Column mappings Silver → Gold
├── framework/
│   ├── ingestion/
│   │   ├── s3_reader.py              # S3 file reader (CSV/JSON/Parquet)
│   │   └── file_parser.py            # Schema inference + rule suggestions
│   ├── bronze/
│   │   ├── table_manager.py          # Auto DDL for Bronze tables
│   │   ├── quarantine_engine.py      # Rule evaluation + record splitting
│   │   └── bronze_loader.py          # Full Bronze orchestration
│   ├── silver/
│   │   ├── entity_resolver.py        # Entity detection + Silver table resolution
│   │   ├── schema_manager.py         # Silver DDL + dbt stub generation
│   │   └── silver_loader.py          # Silver orchestration + dbt trigger
│   ├── gold/
│   │   └── gold_trigger.py           # Gold dbt model resolution + trigger
│   └── common/
│       ├── snowflake_client.py       # Snowflake connector wrapper
│       ├── mapping_engine.py         # Config loader (DB-first, YAML fallback)
│       └── logger.py                 # Centralised loguru logger
├── dbt/
│   ├── models/
│   │   ├── silver/                   # Incremental Silver dbt models
│   │   └── gold/                     # Table Gold models (dims + fact)
│   ├── seeds/                        # CSV seed files for CONFIG tables
│   ├── macros/
│   │   ├── generate_silver_select.sql  # Dynamic mapping-driven SELECT
│   │   └── generate_gold_select.sql
│   ├── dbt_project.yml
│   └── profiles.yml
├── sql/
│   ├── 01_setup_database.sql         # DB + schema creation
│   ├── 02_setup_stage.sql            # S3 external stage
│   ├── 03_setup_config_tables.sql    # CONFIG schema + seed data
│   └── 04_setup_quarantine_table.sql # BRONZE.QUARANTINE table
├── tests/                            # pytest unit tests (no Snowflake required)
├── main.py                           # CLI entry point
├── requirements.txt
└── .env.example
```

---

## Setup

### 1. Prerequisites

- Python 3.10+
- Snowflake account with SYSADMIN role
- AWS S3 bucket
- dbt 1.8+ (`pip install dbt-snowflake`)

### 2. Clone and install

```bash
git clone <repo>
cd data-framework-lakehouse
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure environment

```bash
cp .env.example .env
# Edit .env with your Snowflake credentials and S3 bucket details
```

### 4. Bootstrap Snowflake

Run these SQL scripts **in order** in your Snowflake worksheet:

```sql
-- As SYSADMIN
source sql/01_setup_database.sql
source sql/03_setup_config_tables.sql
source sql/04_setup_quarantine_table.sql

-- As ACCOUNTADMIN (for S3 integration)
source sql/02_setup_stage.sql
```

### 5. Seed dbt config tables

```bash
python main.py seed
```

This populates `CONFIG.ENTITY_REGISTRY`, `CONFIG.BRONZE_TO_SILVER_MAPPING`,
`CONFIG.SILVER_TO_GOLD_MAPPING`, and `CONFIG.QUARANTINE_RULES` from the CSV seeds.

### 6. Validate connectivity

```bash
python main.py validate
```

---

## Usage

### Run the full pipeline

```bash
# Process a single file
python main.py run --s3-path s3://your-bucket/incoming/plan_data.csv

# Process all files in a prefix
python main.py run --s3-path s3://your-bucket/incoming/

# Skip dbt tests after Gold
python main.py run --s3-path s3://your-bucket/incoming/plan_data.csv --skip-tests

# Dry-run — validates everything, no Snowflake writes
python main.py run --s3-path s3://your-bucket/incoming/plan_data.csv --dry-run
```

### Run individual steps

```bash
# Bronze only
python main.py ingest --s3-path s3://your-bucket/incoming/plan_data.csv

# Silver + Gold transforms only (no file ingest)
python main.py transform --target silver
python main.py transform --target gold
python main.py transform --target all

# Suggest Gold model for a new entity
python main.py suggest-gold --entity PLAN
```

---

## Quarantine Rules

Rules are configured in `config/quarantine_rules.yaml` and synced to `CONFIG.QUARANTINE_RULES` via `dbt seed`. The framework supports five rule types:

| Rule type | Description | Example expression |
|---|---|---|
| `null_check` | Column must not be null or empty | `plan_id IS NOT NULL` |
| `regex` | Value must match a pattern | `^\d{2}-\d{7}$` |
| `range` | Numeric value within bounds | `0:100` (min:max) |
| `referential` | Value must be in allowed set | `ACTIVE,INACTIVE,PENDING` |
| `custom` | Pandas eval expression | `amount != '0'` |

**Severity levels:**
- `ERROR` + `QUARANTINE` — record is routed to `BRONZE.QUARANTINE`, excluded from Silver
- `WARNING` + `WARN` — record proceeds to Silver, warning is logged
- `ERROR` + `REJECT` — entire batch is halted (use sparingly)

**Adding a new rule:** Add an entry to `config/quarantine_rules.yaml`, then run `python main.py seed`.

The framework also **suggests rules automatically** when it detects columns with names matching known patterns (EIN, CUSIP, ISIN, email, phone, ZIP). Suggestions are printed to the log for operator review — they are never applied automatically.

---

## Adding a New Entity

1. Add the entity to `config/entity_registry.yaml` with its detection keywords
2. Add column mappings to `config/mapping_tables/bronze_to_silver.yaml`
3. Add Gold mappings to `config/mapping_tables/silver_to_gold.yaml`
4. Run `python main.py seed` to sync to Snowflake
5. Run the pipeline — the Silver table and dbt model stub are **created automatically**

---

## Column Mapping

All transformations between layers are driven by mapping tables:

### Bronze → Silver

```yaml
# config/mapping_tables/bronze_to_silver.yaml
- entity_name:      PLAN
  source_column:    plan_name
  target_column:    PLAN_NAME
  target_data_type: VARCHAR(255)
  transform_expr:   "UPPER(TRIM(plan_name))"   # optional SQL expression
  is_nullable:      false
```

### Silver → Gold

```yaml
# config/mapping_tables/silver_to_gold.yaml
- silver_entity:    PLAN
  silver_column:    PLAN_ID
  gold_table:       "LAKEHOUSE_DB.GOLD.DIM_PLAN"
  gold_column:      PLAN_ID
  aggregation_rule: NONE   # or SUM, COUNT, AVG, MAX, MIN
```

---

## Schema Evolution

- **Bronze**: new columns in an incoming file → `ALTER TABLE ADD COLUMN` automatically
- **Silver**: new mapped columns in config → `ALTER TABLE ADD COLUMN` automatically
- **Gold**: re-run `dbt run --select <model>` — dbt handles `on_schema_change: append_new_columns`

Columns are **never dropped or retyped** by the framework.

---

## Running Tests

```bash
# Run all unit tests (no Snowflake or S3 required)
python -m pytest tests/ -v

# Run a specific test module
python -m pytest tests/test_quarantine_engine.py -v
```

All 114 tests run offline — the Snowflake client is mocked in every test.

---

## Gold Layer Data Model

The default Gold layer follows a **Star Schema**:

```
FACT_PLAN_PERFORMANCE
  ├── FK → DIM_PLAN         (PLAN_ID)
  ├── FK → DIM_PLAN_SPONSOR (SPONSOR_ID)
  └── FK → DIM_ASSET        (ASSET_ID)
```

Run `python main.py suggest-gold --entity <ENTITY>` to get a dbt model template and mapping summary for any entity.

---

## Environment Variables

| Variable | Description |
|---|---|
| `SNOWFLAKE_ACCOUNT` | Snowflake account identifier |
| `SNOWFLAKE_USER` | Snowflake username |
| `SNOWFLAKE_PASSWORD` | Snowflake password |
| `SNOWFLAKE_ROLE` | Role (default: SYSADMIN) |
| `SNOWFLAKE_WAREHOUSE` | Compute warehouse |
| `SNOWFLAKE_DATABASE` | Database (default: LAKEHOUSE_DB) |
| `AWS_ACCESS_KEY_ID` | AWS access key |
| `AWS_SECRET_ACCESS_KEY` | AWS secret key |
| `AWS_REGION` | AWS region (default: us-east-1) |
| `S3_BUCKET_NAME` | Source S3 bucket |
| `DBT_PROJECT_DIR` | Path to dbt project (default: ./dbt) |
| `DBT_PROFILES_DIR` | Path to dbt profiles (default: ./dbt) |
| `LOG_LEVEL` | Log level: DEBUG / INFO / WARNING / ERROR |
| `DRY_RUN` | Set `true` to skip all Snowflake writes |
| `QUARANTINE_ENABLED` | Set `false` to bypass quarantine (default: true) |

---

## Deploying with Astronomer Cosmos

[Astronomer Cosmos](https://astronomer.github.io/astronomer-cosmos/) renders each dbt model as a native Airflow task, giving you full lineage, per-model retries, and dbt test tasks automatically paired with every model.

### Architecture with Cosmos

```
Airflow DAG: lakehouse_full_pipeline
│
├── validate_connection          (PythonOperator)
│
├── bronze_ingest                (PythonOperator — S3 → Snowflake Bronze)
│
├── check_entities               (BranchPythonOperator)
│       │                    │
├── silver_ddl               no_entities_detected
│   (PythonOperator —        (EmptyOperator — skip branch)
│    CREATE/ALTER Silver
│    tables)
│
├── silver_transform             (Cosmos DbtTaskGroup — tag:silver)
│   ├── plan.run
│   ├── plan.test
│   ├── plan_sponsor.run
│   ├── plan_sponsor.test
│   ├── asset.run
│   └── asset.test
│
├── gold_transform               (Cosmos DbtTaskGroup — tag:gold)
│   ├── dim_plan.run
│   ├── dim_plan.test
│   ├── dim_plan_sponsor.run
│   ├── dim_asset.run
│   └── fact_plan_performance.run
│
└── pipeline_complete            (EmptyOperator)
```

A second DAG `lakehouse_bronze_ingest` runs Bronze-only ingestion on a 15-minute schedule with an S3KeySensor for event-driven triggering.

---

### Local Setup with Docker Compose

#### Prerequisites
- Docker Desktop
- `.env` file populated from `.env.example`

#### Steps

```bash
# 1. Copy and fill in credentials
cp .env.example .env

# 2. Build the image
docker compose build

# 3. Initialise the Airflow database and create admin user
docker compose up airflow-init

# 4. Start all services
docker compose up -d

# 5. Open Airflow UI
open http://localhost:8080
# Login: admin / admin
```

#### Add the Snowflake connection in Airflow UI

1. Go to **Admin → Connections → Add**
2. Set:

| Field | Value |
|---|---|
| Connection ID | `snowflake_default` |
| Connection Type | `Snowflake` |
| Host | `<your_account>.snowflakecomputing.com` |
| Schema | `SILVER` |
| Login | your Snowflake username |
| Password | your Snowflake password |
| Extra | `{"warehouse": "...", "role": "SYSADMIN", "database": "LAKEHOUSE_DB"}` |

Cosmos reads this connection and generates the dbt `profiles.yml` at runtime — no credentials in the image.

#### Add the AWS connection

1. Go to **Admin → Connections → Add**
2. Set:

| Field | Value |
|---|---|
| Connection ID | `aws_default` |
| Connection Type | `Amazon Web Services` |
| Login | `AWS_ACCESS_KEY_ID` |
| Password | `AWS_SECRET_ACCESS_KEY` |
| Extra | `{"region_name": "us-east-1"}` |

---

### Triggering a Pipeline Run

**Manual trigger with a specific file:**
```
Airflow UI → DAGs → lakehouse_full_pipeline → Trigger DAG w/ Config
{
  "s3_path": "s3://your-bucket/incoming/plan_data.csv",
  "dry_run": false
}
```

**Via Airflow REST API:**
```bash
curl -X POST http://localhost:8080/api/v1/dags/lakehouse_full_pipeline/dagRuns \
  -H "Content-Type: application/json" \
  -u admin:admin \
  -d '{"conf": {"s3_path": "s3://your-bucket/incoming/plan_data.csv"}}'
```

**Via Airflow Variable (scheduled runs):**
Set `LAKEHOUSE_S3_PATH` in **Admin → Variables** to your default S3 prefix.
The daily schedule will pick it up automatically.

---

### Deploying to Astronomer Cloud

1. Install the [Astro CLI](https://docs.astronomer.io/astro/cli/install-cli)
2. Authenticate and deploy:

```bash
# Login
astro login

# Create a new Astro deployment (first time)
astro deployment create --name lakehouse-prod

# Deploy the image
astro deploy

# Trigger a run
astro run lakehouse_full_pipeline
```

3. Set your Snowflake and AWS connections in the Astro UI under **Deployments → <your deployment> → Connections**.

4. Set the Airflow Variable `LAKEHOUSE_S3_PATH` under **Deployments → Variables**.

---

### DAG Reference

| DAG | Schedule | Purpose |
|---|---|---|
| `lakehouse_full_pipeline` | Daily 02:00 UTC | Full Bronze → Silver → Gold pipeline |
| `lakehouse_bronze_ingest` | Every 15 min | Bronze-only, sensor-triggered on S3 file arrival |

### Key Files

```
airflow/
├── dags/
│   ├── lakehouse_pipeline.py     # Full medallion DAG (Cosmos Silver + Gold)
│   └── lakehouse_bronze_only.py  # Bronze-only ingest with S3KeySensor
├── plugins/
│   └── lakehouse_operators.py    # Task callables (ingest, DDL, branch)
└── requirements.txt              # Airflow image dependencies
Dockerfile                        # Astronomer Runtime image
docker-compose.yaml               # Local dev environment
```

### Airflow Variables

| Variable | Description | Default |
|---|---|---|
| `LAKEHOUSE_S3_PATH` | Default S3 path for scheduled runs | — |
| `LAKEHOUSE_DBT_TARGET` | dbt target (`dev` or `prod`) | `dev` |

### Execution Modes

The Cosmos `DbtTaskGroup` is configured with `ExecutionMode.LOCAL` by default (runs dbt in the same worker process). For production deployments requiring dependency isolation, switch to:

- `ExecutionMode.VIRTUALENV` — each dbt task runs in its own Python virtualenv
- `ExecutionMode.KUBERNETES` — each dbt task runs in a dedicated K8s pod

Change `execution_mode` in `airflow/dags/lakehouse_pipeline.py` under `_execution_config`.
