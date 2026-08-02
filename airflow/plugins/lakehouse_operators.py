"""
airflow/plugins/lakehouse_operators.py

Custom Airflow operator wrappers for each lakehouse pipeline stage.
These are thin callables used inside PythonOperator tasks so that the
DAG file stays clean and all framework logic lives in the framework/.

Each callable receives its parameters from Airflow's task context /
XCom so values flow naturally between tasks.

Operators:
  run_bronze_ingest    — S3 → Bronze (reads s3_path from dag_run.conf or Variable)
  run_silver_ddl       — Entity detection + Silver table CREATE/ALTER
  push_entities_xcom   — Pushes detected entities to XCom for downstream tasks
  validate_connection  — Smoke-test Snowflake connectivity at DAG start
"""

from __future__ import annotations

import json
import os

from airflow.models import Variable
from airflow.utils.context import Context

from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)


# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────

def _get_s3_path(context: Context) -> str:
    """
    Resolve the S3 path to process in this DAG run.

    Priority order:
      1. dag_run.conf["s3_path"]  — set when triggering manually or via API
      2. Airflow Variable LAKEHOUSE_S3_PATH
      3. Environment variable S3_BUCKET_NAME + S3_PREFIX

    Raises:
        ValueError: if no S3 path can be resolved.
    """
    conf     = context.get("dag_run").conf or {}
    s3_path  = conf.get("s3_path")

    if not s3_path:
        s3_path = Variable.get("LAKEHOUSE_S3_PATH", default_var=None)

    if not s3_path:
        bucket = os.getenv("S3_BUCKET_NAME")
        prefix = os.getenv("S3_PREFIX", "incoming/")
        if bucket:
            s3_path = f"s3://{bucket}/{prefix}"

    if not s3_path:
        raise ValueError(
            "No S3 path found. Set dag_run.conf['s3_path'], "
            "Airflow Variable LAKEHOUSE_S3_PATH, or env S3_BUCKET_NAME."
        )
    return s3_path


def _get_batch_id(context: Context) -> str:
    """Use the Airflow run_id as the batch_id for full traceability."""
    return context["run_id"]


def _build_client_and_engine() -> tuple[SnowflakeClient, MappingEngine]:
    client = SnowflakeClient()
    engine = MappingEngine(snowflake_client=client)
    return client, engine


# ──────────────────────────────────────────────────────────────
# Task callables
# ──────────────────────────────────────────────────────────────

def validate_connection(**context) -> dict:
    """
    Smoke-test Snowflake connectivity.
    Runs at DAG start so failures are caught before expensive work begins.

    XCom push:
        snowflake_version — Snowflake server version string.
    """
    log.info("Validating Snowflake connectivity...")
    client = SnowflakeClient()
    rows   = client.execute_query("SELECT CURRENT_VERSION() AS VER")
    client.close()
    ver = rows[0]["VER"] if rows else "unknown"
    log.info("Snowflake OK — version={ver}", ver=ver)
    return {"snowflake_version": ver}


def run_bronze_ingest(**context) -> dict:
    """
    Ingest file(s) from S3 into the Bronze layer.

    Reads s3_path from dag_run.conf → Airflow Variable → env var.

    XCom push (return value):
        table_entities — JSON-serialisable dict:
            { "LAKEHOUSE_DB.BRONZE.RAW_PLAN": ["PLAN", "PLAN_SPONSOR"], … }
    """
    from framework.bronze.bronze_loader import BronzeLoader
    from framework.ingestion.s3_reader import S3Reader

    s3_path  = _get_s3_path(context)
    batch_id = _get_batch_id(context)
    dry_run  = context.get("dag_run").conf.get("dry_run", False)

    log.info(
        "Bronze ingest  s3_path={s3}  batch={batch}  dry_run={dry}",
        s3=s3_path, batch=batch_id, dry=dry_run,
    )

    client, engine = _build_client_and_engine()
    reader  = S3Reader(s3_path)
    loader  = BronzeLoader(snowflake_client=client, mapping_engine=engine)

    table_entities: dict[str, list[str]] = {}

    for file_meta in reader.list_files():
        df = reader.read_file(file_meta)
        if df is None or df.empty:
            log.warning("Empty file skipped: {f}", f=file_meta.s3_path)
            continue

        result = loader.load(
            df        = df,
            file_meta = file_meta,
            batch_id  = batch_id,
            dry_run   = dry_run,
        )
        if result.bronze_table:
            table_entities[result.bronze_table] = result.entities_detected

        if result.suggested_rules:
            log.info(
                "{n} quarantine rule suggestion(s) for {file}",
                n=len(result.suggested_rules),
                file=file_meta.file_name,
            )

    client.close()
    log.info(
        "Bronze ingest complete — {n} table(s) loaded.",
        n=len(table_entities),
    )
    # Return value is automatically pushed to XCom by Airflow
    return table_entities


def run_silver_ddl(**context) -> list[str]:
    """
    Resolve entities from Bronze ingest XCom output, then
    CREATE or ALTER Silver tables as needed.

    Does NOT run dbt — that is handled by Cosmos DbtTaskGroup.
    Returns the list of entity names for the Cosmos selector.

    XCom push (return value):
        List of entity names that were resolved, e.g. ["PLAN", "PLAN_SPONSOR"]
    """
    from framework.silver.entity_resolver import EntityResolver
    from framework.silver.schema_manager import SilverSchemaManager

    ti           = context["ti"]
    dry_run      = context.get("dag_run").conf.get("dry_run", False)

    # Pull Bronze output from XCom
    table_entities: dict = ti.xcom_pull(
        task_ids = "bronze_ingest",
        key      = "return_value",
    ) or {}

    if not table_entities:
        log.warning("No Bronze tables in XCom — skipping Silver DDL.")
        return []

    client, engine = _build_client_and_engine()
    resolver    = EntityResolver(snowflake_client=client, mapping_engine=engine)
    schema_mgr  = SilverSchemaManager(snowflake_client=client, mapping_engine=engine)

    processed_entities: list[str] = []

    for fq_table, entities in table_entities.items():
        simple_table = fq_table.split(".")[-1]
        cols         = client.get_table_columns("BRONZE", simple_table)
        col_names    = [r["COLUMN_NAME"] for r in cols]

        for entity_name in entities:
            resolution = resolver.resolve_by_entity_name(
                bronze_table = simple_table,
                entity_name  = entity_name,
                columns      = col_names,
            )
            if resolution:
                schema_mgr.ensure_table(resolution, dry_run=dry_run)
                if entity_name not in processed_entities:
                    processed_entities.append(entity_name)

    client.close()
    log.info(
        "Silver DDL complete — entities={entities}",
        entities=processed_entities,
    )
    return processed_entities


def check_entities_detected(**context) -> str:
    """
    Branch operator callable — checks whether any entities were detected
    in Bronze ingest. Returns the task_id to proceed to.

    Used with BranchPythonOperator to skip Silver/Gold when Bronze is empty.
    """
    ti            = context["ti"]
    table_entities = ti.xcom_pull(task_ids="bronze_ingest", key="return_value") or {}
    all_entities   = [e for entities in table_entities.values() for e in entities]

    if all_entities:
        log.info("Entities detected: {e} — proceeding to Silver.", e=all_entities)
        return "silver_ddl"
    else:
        log.warning("No entities detected — skipping Silver and Gold.")
        return "no_entities_detected"
