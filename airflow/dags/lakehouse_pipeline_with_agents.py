"""
airflow/dags/lakehouse_pipeline_with_agents.py

Full Medallion Pipeline DAG — with Agents
==========================================
Extends the base pipeline with all 4 intelligent agents:

  1. Discovery Agent   — profiles every file, detects PII + schema drift
  2. Mapping Agent     — LLM (Bedrock/Claude) suggests Silver/Gold mappings
                         for unmapped columns
  3. Notification Agent— notifies on load success, quarantine, PII, failures
  4. Self-Healing Agent— on_failure_callback for every task; classifies and
                         attempts automated recovery

Full DAG structure:

  validate_connection
        │
  bronze_ingest          (PythonOperator)
        │
  run_discovery_agent    (PythonOperator — profile + PII + drift)
        │
  run_mapping_agent      (PythonOperator — LLM mapping suggestions)
        │
  check_entities         (BranchPythonOperator)
        │                         │
  silver_ddl                no_entities_detected
        │
  silver_transform       (Cosmos DbtTaskGroup — tag:silver)
        │
  gold_transform         (Cosmos DbtTaskGroup — tag:gold)
        │
  notify_pipeline_done   (PythonOperator — send success notification)
        │
  pipeline_complete      (EmptyOperator)

The Self-Healing Agent runs automatically via on_failure_callback
on bronze_ingest, silver_ddl, and both Cosmos task groups.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.context import Context

# Astronomer Cosmos
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

# Framework imports
from plugins.lakehouse_operators import (
    check_entities_detected,
    run_bronze_ingest,
    run_silver_ddl,
    validate_connection,
    _build_client_and_engine,
    _get_batch_id,
)

# ──────────────────────────────────────────────────────────────
# Config
# ──────────────────────────────────────────────────────────────
DBT_PROJECT_PATH  = Path(os.getenv("DBT_PROJECT_DIR", "/usr/local/airflow/dbt"))
SNOWFLAKE_CONN_ID = os.getenv("SNOWFLAKE_CONN_ID", "snowflake_default")
DBT_TARGET        = Variable.get("LAKEHOUSE_DBT_TARGET", default_var="dev")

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
_project_config   = ProjectConfig(dbt_project_path=DBT_PROJECT_PATH)
_execution_config = ExecutionConfig(execution_mode=ExecutionMode.LOCAL)

# ──────────────────────────────────────────────────────────────
# Agent task callables
# ──────────────────────────────────────────────────────────────

def run_discovery_agent(**context) -> dict:
    """
    Profile the file loaded in the previous Bronze task.
    Reads the table_entities XCom from bronze_ingest and profiles
    each Bronze table using the DiscoveryAgent.

    XCom push:
        discovery_summary — dict with pii_columns, unmapped_columns,
                             schema_drift_columns per entity.
    """
    from framework.agents.discovery_agent import DiscoveryAgent

    ti             = context["ti"]
    batch_id       = _get_batch_id(context)
    dry_run        = context.get("dag_run").conf.get("dry_run", False)
    table_entities: dict = ti.xcom_pull(task_ids="bronze_ingest", key="return_value") or {}

    if not table_entities:
        return {}

    client, engine = _build_client_and_engine()
    agent          = DiscoveryAgent(snowflake_client=client, mapping_engine=engine)
    summaries      = {}

    for fq_table, entities in table_entities.items():
        # Fetch the raw data back from the Bronze table for profiling
        simple_table = fq_table.split(".")[-1]
        try:
            import pandas as pd
            rows = client.execute_query(
                f"SELECT * FROM {fq_table} WHERE _BATCH_ID = %s LIMIT 10000",
                (batch_id,),
            )
            if not rows:
                continue
            df = pd.DataFrame(rows)
        except Exception as exc:
            import logging
            logging.getLogger(__name__).warning(f"Could not fetch {fq_table} for profiling: {exc}")
            continue

        for entity in entities:
            report = agent.run(
                df           = df,
                batch_id     = batch_id,
                source_file  = ti.xcom_pull(task_ids="bronze_ingest", key="source_file") or fq_table,
                bronze_table = fq_table,
                entity_name  = entity,
                dry_run      = dry_run,
            )
            summaries[entity] = report.to_summary_dict()

    client.close()
    return summaries


def run_mapping_agent(**context) -> dict:
    """
    Run the Mapping Agent for any unmapped columns found by Discovery.
    Only fires if discovery found unmapped columns.

    XCom push:
        mapping_suggestions — dict of entity → list of suggestion dicts.
    """
    from framework.agents.discovery_agent import DiscoveryAgent, DiscoveryReport, ColumnProfile
    from framework.agents.mapping_agent import MappingAgent

    ti              = context["ti"]
    batch_id        = _get_batch_id(context)
    dry_run         = context.get("dag_run").conf.get("dry_run", False)
    discovery_data: dict = ti.xcom_pull(task_ids="run_discovery_agent", key="return_value") or {}

    if not discovery_data:
        return {}

    # Check if any entity has unmapped columns
    has_unmapped = any(
        d.get("unmapped_columns") for d in discovery_data.values()
    )
    if not has_unmapped:
        return {}

    client, engine  = _build_client_and_engine()
    agent           = MappingAgent(snowflake_client=client, mapping_engine=engine)
    all_suggestions = {}

    for entity_name, summary in discovery_data.items():
        unmapped = summary.get("unmapped_columns", [])
        if not unmapped:
            continue

        # Reconstruct a minimal DiscoveryReport from summary
        col_profiles = [
            ColumnProfile(
                column_name      = col,
                inferred_type    = "VARCHAR",
                null_pct         = 0.0,
                distinct_count   = 0,
                min_value        = None,
                max_value        = None,
                mean_value       = None,
                sample_values    = [],
                is_unmapped      = True,
            )
            for col in unmapped
        ]
        report = DiscoveryReport(
            batch_id        = batch_id,
            source_file     = summary.get("source_file", ""),
            bronze_table    = summary.get("bronze_table", ""),
            entity_name     = entity_name,
            total_rows      = summary.get("total_rows", 0),
            total_columns   = summary.get("total_columns", 0),
            column_profiles = col_profiles,
        )

        suggestions = agent.run(
            discovery_report = report,
            dry_run          = dry_run,
        )
        all_suggestions[entity_name] = [
            {
                "bronze_column":           s.bronze_column,
                "suggested_silver_column": s.suggested_silver_column,
                "confidence_level":        s.confidence_level,
                "confidence_score":        s.confidence_score,
                "llm_reasoning":           s.llm_reasoning,
            }
            for s in suggestions
        ]

    client.close()
    return all_suggestions


def notify_pipeline_done(**context) -> None:
    """
    Send a load-complete notification with full pipeline summary.
    Pulls XCom values from upstream tasks.
    """
    from framework.agents.notification_agent import NotificationAgent

    ti              = context["ti"]
    batch_id        = _get_batch_id(context)
    dry_run         = context.get("dag_run").conf.get("dry_run", False)
    table_entities: dict  = ti.xcom_pull(task_ids="bronze_ingest",        key="return_value") or {}
    discovery_data: dict  = ti.xcom_pull(task_ids="run_discovery_agent",  key="return_value") or {}
    suggestions:    dict  = ti.xcom_pull(task_ids="run_mapping_agent",    key="return_value") or {}

    # Collect aggregated stats from all entities
    all_entities     = [e for ents in table_entities.values() for e in ents]
    all_pii          = [c for d in discovery_data.values() for c in d.get("pii_columns", [])]
    all_unmapped     = [c for d in discovery_data.values() for c in d.get("unmapped_columns", [])]
    suggestion_count = sum(len(v) for v in suggestions.values())

    source_files = list(table_entities.keys())

    client, _ = _build_client_and_engine()
    agent     = NotificationAgent(snowflake_client=client)

    notif_ctx = {
        "source_file":       ", ".join(source_files),
        "bronze_table":      ", ".join(source_files),
        "rows_total":        0,
        "rows_loaded":       0,
        "rows_quarantined":  0,
        "quarantine_rate":   "0.0%",
        "entities":          all_entities,
        "pii_columns":       all_pii,
        "unmapped_columns":  all_unmapped,
        "suggestion_count":  suggestion_count,
        "batch_id":          batch_id,
    }

    from framework.agents.notification_agent import NotificationType
    agent.notify(
        notification_type = NotificationType.LOAD_SUCCESS,
        context           = notif_ctx,
        batch_id          = batch_id,
        dry_run           = dry_run,
    )

    if all_pii:
        agent.notify(
            notification_type = NotificationType.PII_DETECTED,
            context           = {**notif_ctx, "entity_name": ", ".join(all_entities)},
            batch_id          = batch_id,
            dry_run           = dry_run,
        )

    if all_unmapped:
        agent.notify(
            notification_type = NotificationType.UNMAPPED_COLUMNS,
            context           = {
                **notif_ctx,
                "entity_name":      ", ".join(all_entities),
                "suggestion_count": suggestion_count,
            },
            batch_id = batch_id,
            dry_run  = dry_run,
        )
    client.close()


# ──────────────────────────────────────────────────────────────
# on_failure_callback — Self-Healing Agent
# ──────────────────────────────────────────────────────────────

def on_task_failure(context: Context) -> None:
    """
    Attached as on_failure_callback to all critical tasks.
    Classifies the failure and attempts automated recovery.
    """
    from framework.agents.notification_agent import NotificationAgent, NotificationType
    from framework.agents.self_healing_agent import SelfHealingAgent

    client, _ = _build_client_and_engine()
    notif     = NotificationAgent(snowflake_client=client)
    healer    = SelfHealingAgent(snowflake_client=client, notification_agent=notif)
    healer.handle_failure(context)
    client.close()


# ──────────────────────────────────────────────────────────────
# Default task args
# ──────────────────────────────────────────────────────────────
_default_args = {
    "owner":                     "data-engineering",
    "retries":                   2,
    "retry_delay":               timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "email_on_failure":          False,
    "on_failure_callback":       on_task_failure,   # Self-Healing on every task
}

# ──────────────────────────────────────────────────────────────
# DAG
# ──────────────────────────────────────────────────────────────
with DAG(
    dag_id          = "lakehouse_pipeline_with_agents",
    description     = "Medallion pipeline with Discovery, Mapping, Notification, and Self-Healing agents",
    schedule        = "0 2 * * *",
    start_date      = datetime(2024, 1, 1),
    catchup         = False,
    max_active_runs = 1,
    default_args    = _default_args,
    tags            = ["lakehouse", "medallion", "agents", "cosmos"],
    doc_md          = __doc__,
    params          = {"s3_path": "", "dry_run": False},
) as dag:

    # ── 0. Validate ──────────────────────────────────────────
    validate = PythonOperator(
        task_id         = "validate_connection",
        python_callable = validate_connection,
    )

    # ── 1. Bronze ingest ─────────────────────────────────────
    bronze_ingest = PythonOperator(
        task_id         = "bronze_ingest",
        python_callable = run_bronze_ingest,
    )

    # ── 2. Discovery Agent ───────────────────────────────────
    discovery = PythonOperator(
        task_id         = "run_discovery_agent",
        python_callable = run_discovery_agent,
    )

    # ── 3. Mapping Agent ─────────────────────────────────────
    mapping = PythonOperator(
        task_id         = "run_mapping_agent",
        python_callable = run_mapping_agent,
    )

    # ── 4. Branch ────────────────────────────────────────────
    branch = BranchPythonOperator(
        task_id         = "check_entities",
        python_callable = check_entities_detected,
    )

    no_entities = EmptyOperator(task_id="no_entities_detected")

    # ── 5. Silver DDL ────────────────────────────────────────
    silver_ddl = PythonOperator(
        task_id         = "silver_ddl",
        python_callable = run_silver_ddl,
    )

    # ── 6. Silver transform (Cosmos) ─────────────────────────
    silver_transform = DbtTaskGroup(
        group_id         = "silver_transform",
        project_config   = _project_config,
        profile_config   = _profile_config,
        execution_config = _execution_config,
        render_config    = RenderConfig(
            select           = ["tag:silver"],
            dbt_project_path = DBT_PROJECT_PATH,
        ),
        default_args = _default_args,
    )

    # ── 7. Gold transform (Cosmos) ───────────────────────────
    gold_transform = DbtTaskGroup(
        group_id         = "gold_transform",
        project_config   = _project_config,
        profile_config   = _profile_config,
        execution_config = _execution_config,
        render_config    = RenderConfig(
            select           = ["tag:gold"],
            dbt_project_path = DBT_PROJECT_PATH,
        ),
        default_args = _default_args,
    )

    # ── 8. Notification ──────────────────────────────────────
    notify_done = PythonOperator(
        task_id         = "notify_pipeline_done",
        python_callable = notify_pipeline_done,
        trigger_rule    = "none_failed_min_one_success",
    )

    # ── 9. Done ──────────────────────────────────────────────
    pipeline_complete = EmptyOperator(
        task_id      = "pipeline_complete",
        trigger_rule = "none_failed_min_one_success",
    )

    # ── Task dependencies ─────────────────────────────────────
    (
        validate
        >> bronze_ingest
        >> discovery
        >> mapping
        >> branch
        >> [silver_ddl, no_entities]
    )

    silver_ddl     >> silver_transform >> gold_transform >> notify_done
    no_entities    >> notify_done
    notify_done    >> pipeline_complete
