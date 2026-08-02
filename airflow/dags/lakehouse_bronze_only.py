"""
airflow/dags/lakehouse_bronze_only.py

Bronze-Only Ingest DAG
=======================
A lightweight DAG that only runs the S3 → Bronze ingestion step.

Use cases:
  - High-frequency file arrivals (ingest every 15 min, transform hourly)
  - Decoupling ingest frequency from transform frequency
  - Reprocessing a specific file without re-running Silver/Gold
  - Testing Bronze ingest in isolation

This DAG uses an S3KeySensor to wait for a new file at the configured
prefix before triggering ingestion. For event-driven triggering from
EventBridge / S3 notifications, use the Airflow REST API instead:

    POST /api/v1/dags/lakehouse_bronze_ingest/dagRuns
    Body: {"conf": {"s3_path": "s3://bucket/incoming/plan.csv"}}

Triggering:
  - Sensor-based: polls S3 prefix every 60 s, triggers when file found
  - Manual:       Trigger DAG w/ Config {"s3_path": "s3://…/plan.csv"}
  - API:          POST dagRun with conf
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

from plugins.lakehouse_operators import run_bronze_ingest, validate_connection

# ──────────────────────────────────────────────────────────────
# Config
# ──────────────────────────────────────────────────────────────
AWS_CONN_ID    = os.getenv("AWS_CONN_ID",    "aws_default")
S3_BUCKET      = os.getenv("S3_BUCKET_NAME", "your-lakehouse-bucket")
S3_PREFIX      = os.getenv("S3_PREFIX",      "incoming/")

_default_args = {
    "owner":            "data-engineering",
    "retries":          3,
    "retry_delay":      timedelta(minutes=2),
    "email_on_failure": False,
    "email_on_retry":   False,
}

# ──────────────────────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────────────────────
with DAG(
    dag_id          = "lakehouse_bronze_ingest",
    description     = "S3 → Bronze ingest only. Sensor-triggered or manual.",
    schedule        = "*/15 * * * *",    # poll every 15 minutes
    start_date      = datetime(2024, 1, 1),
    catchup         = False,
    max_active_runs = 3,                 # allow parallel ingest runs
    default_args    = _default_args,
    tags            = ["lakehouse", "bronze", "ingest"],
    doc_md          = __doc__,
    params          = {
        "s3_path": "",
        "dry_run": False,
    },
) as dag:

    # ── Wait for a new file in the S3 prefix ─────────────────
    # Soft-fail: if the sensor times out (no file), mark as skipped.
    wait_for_file = S3KeySensor(
        task_id           = "wait_for_s3_file",
        bucket_name       = S3_BUCKET,
        bucket_key        = S3_PREFIX + "*",   # any file under the prefix
        wildcard_match    = True,
        aws_conn_id       = AWS_CONN_ID,
        timeout           = 60 * 14,           # 14 min — just under schedule interval
        poke_interval     = 60,                # check every minute
        mode              = "reschedule",      # release worker slot between pokes
        soft_fail         = True,              # skip (not fail) if no file found
        deferrable        = True,              # use async sensor if available
    )

    # ── Smoke-test Snowflake ──────────────────────────────────
    validate = PythonOperator(
        task_id         = "validate_connection",
        python_callable = validate_connection,
    )

    # ── Bronze ingest ─────────────────────────────────────────
    ingest = PythonOperator(
        task_id         = "bronze_ingest",
        python_callable = run_bronze_ingest,
    )

    # ── Done marker ───────────────────────────────────────────
    done = EmptyOperator(
        task_id      = "ingest_complete",
        trigger_rule = "none_failed_min_one_success",
    )

    # ── Dependencies ──────────────────────────────────────────
    wait_for_file >> validate >> ingest >> done
