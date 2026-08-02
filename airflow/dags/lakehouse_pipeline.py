"""
airflow/dags/lakehouse_pipeline.py

Full Medallion Pipeline DAG
============================
Orchestrates the complete Bronze → Silver → Gold pipeline using
Astronomer Cosmos for the dbt layers.

DAG structure:
  validate_connection
        │
  bronze_ingest          (PythonOperator — S3 → Snowflake Bronze)
        │
  check_entities         (BranchPythonOperator)
        │              │
  silver_ddl         no_entities_detected (EmptyOperator — skip branch)
        │
  ┌─────────────────────────────────────────┐
  │  silver_transform  (Cosmos DbtTaskGroup) │
  │  Each Silver dbt model = Airflow task    │
  │  plan → plan_test                        │
  │  plan_sponsor → plan_sponsor_test        │
  │  asset → asset_test                      │
  └───────────────┬─────────────────────────┘
                  │
  ┌─────────────────────────────────────────┐
  │  gold_transform   (Cosmos DbtTaskGroup) │
  │  dim_plan → dim_plan_test               │
  │  dim_plan_sponsor → dim_plan_sponsor_test│
  │  dim_asset → dim_asset_test             │
  │  fact_plan_performance                  │
  └─────────────────────────────────────────┘

Triggering:
  - Scheduled: daily at 02:00 UTC
  - Manual: Airflow UI → Trigger DAG w/ Config:
      {"s3_path": "s3://your-bucket/incoming/plan_data.csv"}
  - API / EventBridge: POST to Airflow API with conf

Configuration via Airflow Variables (fallbacks):
  LAKEHOUSE_S3_PATH    — default S3 prefix to process
  LAKEHOUSE_DBT_TARGET — dbt target (default: dev)
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.models import Variable

# Astronomer Cosmos
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping
from cosmos.constants import ExecutionMode

# Our custom task callables
from plugins.lakehouse_operators import (
    check_entities_detected,
    run_bronze_ingest,
    run_silver_ddl,
    validate_connection,
)

# ──────────────────────────────────────────────────────────────
# Paths
# ──────────────────────────────────────────────────────────────
# dbt project lives at <repo_root>/dbt/
# In Astronomer, mount the repo or copy dbt/ into the image
DBT_PROJECT_PATH = Path(os.getenv("DBT_PROJECT_DIR", "/usr/local/airflow/dbt"))
DBT_PROFILES_PATH = DBT_PROJECT_PATH  # profiles.yml is in the same dir

# Airflow Snowflake connection ID — set this in Airflow UI / secrets backend
SNOWFLAKE_CONN_ID = os.getenv("SNOWFLAKE_CONN_ID", "snowflake_default")

# dbt target (dev / prod)
DBT_TARGET = Variable.get("LAKEHOUSE_DBT_TARGET", default_var="dev")

# ──────────────────────────────────────────────────────────────
# Cosmos configuration
# ──────────────────────────────────────────────────────────────

# Translates the Airflow Snowflake connection → dbt profiles.yml at runtime.
# No profiles.yml credentials needed in the image — Cosmos generates it.
_profile_config = ProfileConfig(
    profile_name    = "lakehouse",
    target_name     = DBT_TARGET,
    profile_mapping = SnowflakeUserPasswordProfileMapping(
        conn_id      = SNOWFLAKE_CONN_ID,
        profile_args = {
            "database": os.getenv("SNOWFLAKE_DATABASE", "LAKEHOUSE_DB"),
            "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", ""),
            "role":      os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
        },
    ),
)

_project_config = ProjectConfig(
    dbt_project_path = DBT_PROJECT_PATH,
)

_execution_config = ExecutionConfig(
    execution_mode = ExecutionMode.LOCAL,   # runs dbt in the same Airflow worker process
    # Switch to ExecutionMode.VIRTUALENV or KUBERNETES for dependency isolation
)

# ──────────────────────────────────────────────────────────────
# Default task args
# ──────────────────────────────────────────────────────────────
_default_args = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
    "email_on_retry":   False,
}

# ──────────────────────────────────────────────────────────────
# DAG definition
# ──────────────────────────────────────────────────────────────
with DAG(
    dag_id            = "lakehouse_full_pipeline",
    description       = "Medallion lakehouse: S3 → Bronze → Silver (Cosmos) → Gold (Cosmos)",
    schedule          = "0 2 * * *",          # daily at 02:00 UTC
    start_date        = datetime(2024, 1, 1),
    catchup           = False,
    max_active_runs   = 1,                    # prevent concurrent runs on same dataset
    default_args      = _default_args,
    tags              = ["lakehouse", "medallion", "dbt", "cosmos"],
    doc_md            = __doc__,
    params            = {
        "s3_path":  "",       # override at trigger time
        "dry_run":  False,
    },
) as dag:

    # ── 0. Validate connectivity ──────────────────────────────
    validate = PythonOperator(
        task_id         = "validate_connection",
        python_callable = validate_connection,
    )

    # ── 1. Bronze ingest ──────────────────────────────────────
    bronze_ingest = PythonOperator(
        task_id         = "bronze_ingest",
        python_callable = run_bronze_ingest,
    )

    # ── 2. Branch: entities found? ────────────────────────────
    branch = BranchPythonOperator(
        task_id         = "check_entities",
        python_callable = check_entities_detected,
    )

    no_entities = EmptyOperator(
        task_id = "no_entities_detected",
    )

    # ── 3. Silver DDL (Python) ────────────────────────────────
    # Creates / evolves Silver tables BEFORE dbt runs.
    # dbt cannot CREATE a table it doesn't know about yet.
    silver_ddl = PythonOperator(
        task_id         = "silver_ddl",
        python_callable = run_silver_ddl,
    )

    # ── 4. Silver transform (Cosmos) ──────────────────────────
    # Cosmos renders each dbt Silver model as a separate Airflow task.
    # Each model also gets a paired *_test task automatically.
    silver_transform = DbtTaskGroup(
        group_id         = "silver_transform",
        project_config   = _project_config,
        profile_config   = _profile_config,
        execution_config = _execution_config,
        render_config    = RenderConfig(
            select          = ["tag:silver"],    # only Silver-tagged models
            dbt_project_path = DBT_PROJECT_PATH,
        ),
        default_args     = _default_args,
    )

    # ── 5. Gold transform (Cosmos) ────────────────────────────
    gold_transform = DbtTaskGroup(
        group_id         = "gold_transform",
        project_config   = _project_config,
        profile_config   = _profile_config,
        execution_config = _execution_config,
        render_config    = RenderConfig(
            select           = ["tag:gold"],     # only Gold-tagged models
            dbt_project_path = DBT_PROJECT_PATH,
        ),
        default_args     = _default_args,
    )

    # ── 6. Pipeline complete marker ───────────────────────────
    pipeline_complete = EmptyOperator(
        task_id             = "pipeline_complete",
        trigger_rule        = "none_failed_min_one_success",
    )

    # ── Task dependencies ─────────────────────────────────────
    (
        validate
        >> bronze_ingest
        >> branch
        >> [silver_ddl, no_entities]
    )

    silver_ddl >> silver_transform >> gold_transform >> pipeline_complete
    no_entities >> pipeline_complete
