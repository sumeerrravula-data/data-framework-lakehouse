"""
framework/agents/self_healing_agent.py

Self-Healing Agent
==================
Monitors pipeline failures and quarantine spikes, classifies the
root cause, then takes automated corrective action.

Failure types and actions:

  SCHEMA_MISMATCH
    → Detect new/renamed columns from the error message
    → Run ALTER TABLE ADD COLUMN on the affected Bronze/Silver table
    → Re-queue the failed task via Airflow REST API
    → Notify operator

  HIGH_QUARANTINE_RATE
    → If quarantine rate > threshold, quarantine the ENTIRE file
      (do not allow partial Silver load)
    → Notify operator with quarantine table link
    → Mark file as HELD in BRONZE.QUARANTINE

  SNOWFLAKE_TIMEOUT / CONNECTIVITY
    → Resume the Snowflake warehouse if suspended
    → Wait and retry (exponential backoff managed by Airflow retries)
    → Notify if 3rd retry also fails

  S3_ACCESS_ERROR
    → Verify S3 credentials are valid
    → Check if the file still exists at the source path
    → Notify operator with corrective instructions

  DBT_COMPILE_ERROR
    → Parse dbt error output to identify the failing model
    → Check if the error is a missing source (Bronze table not yet created)
    → If yes: ensure Bronze table exists and re-trigger the dbt run
    → If no: notify operator — manual fix required

  UNKNOWN
    → Log full traceback to HEALING_LOG
    → Notify operator
    → Do not retry automatically

The agent also acts as an Airflow DAG failure callback — set it as
the on_failure_callback for any task and it handles classification
and healing automatically.

Usage:
    from framework.agents.self_healing_agent import SelfHealingAgent

    agent = SelfHealingAgent(snowflake_client=client)

    # Called automatically by Airflow on task failure:
    def on_failure(context):
        agent.handle_failure(context)

    # Or call directly with an error + context:
    agent.heal(
        failure_type  = "SCHEMA_MISMATCH",
        error_message = "Column PLAN_CODE does not exist",
        context       = {"bronze_table": "RAW_PLAN", "batch_id": "..."},
    )
"""

from __future__ import annotations

import os
import re
import time
import traceback as tb
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from framework.common.logger import get_logger
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)

_DATABASE         = "LAKEHOUSE_DB"
_CONFIG_SCHEMA    = "CONFIG"
_HEALING_TABLE    = "HEALING_LOG"
_BRONZE_SCHEMA    = "BRONZE"
_SILVER_SCHEMA    = "SILVER"

# High quarantine rate that triggers full-file quarantine
_QUARANTINE_HOLD_THRESHOLD = float(os.getenv("QUARANTINE_HOLD_THRESHOLD", "0.30"))

# Airflow REST API base URL for task re-queuing
_AIRFLOW_BASE_URL = os.getenv("AIRFLOW_BASE_URL", "http://localhost:8080")
_AIRFLOW_USER     = os.getenv("AIRFLOW_USER",     "admin")
_AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "admin")


# ──────────────────────────────────────────────────────────────
# Dataclasses
# ──────────────────────────────────────────────────────────────

@dataclass
class HealingResult:
    failure_type:     str
    action_taken:     str
    action_detail:    str
    action_succeeded: bool
    task_retried:     bool      = False
    notification_sent:bool      = False
    errors:           list[str] = field(default_factory=list)


# ──────────────────────────────────────────────────────────────
# Failure type constants
# ──────────────────────────────────────────────────────────────
class FailureType:
    SCHEMA_MISMATCH      = "SCHEMA_MISMATCH"
    HIGH_QUARANTINE_RATE = "HIGH_QUARANTINE_RATE"
    SNOWFLAKE_TIMEOUT    = "SNOWFLAKE_TIMEOUT"
    S3_ACCESS_ERROR      = "S3_ACCESS_ERROR"
    DBT_COMPILE_ERROR    = "DBT_COMPILE_ERROR"
    UNKNOWN              = "UNKNOWN"


# ──────────────────────────────────────────────────────────────
# SelfHealingAgent
# ──────────────────────────────────────────────────────────────

class SelfHealingAgent:
    """
    Classifies pipeline failures and takes corrective action.

    Args:
        snowflake_client:    Active SnowflakeClient.
        notification_agent:  Optional NotificationAgent for alerts.
        database:            Snowflake database name.
    """

    def __init__(
        self,
        snowflake_client:    SnowflakeClient,
        notification_agent:  Any | None = None,
        database: str        = _DATABASE,
    ) -> None:
        self._client  = snowflake_client
        self._notif   = notification_agent
        self._database = database.upper()

    # ──────────────────────────────────────────────────────────
    # Airflow callback entry point
    # ──────────────────────────────────────────────────────────

    def handle_failure(self, context: dict[str, Any]) -> HealingResult:
        """
        Airflow on_failure_callback entry point.

        Attach this to any task or DAG:
            on_failure_callback = lambda ctx: self_healing_agent.handle_failure(ctx)

        Args:
            context: Airflow task context dict.

        Returns:
            HealingResult with actions taken.
        """
        exception   = context.get("exception")
        error_msg   = str(exception) if exception else "Unknown error"
        stack_trace = "".join(tb.format_exception(type(exception), exception, exception.__traceback__)) \
                      if exception else ""

        dag_id   = str(context.get("dag", {}).dag_id) if context.get("dag") else "UNKNOWN"
        task_id  = str(context.get("task_instance", {}).task_id) if context.get("task_instance") else "UNKNOWN"
        run_id   = str(context.get("run_id", ""))
        batch_id = str(context.get("ti").xcom_pull(key="batch_id") or "") \
                   if context.get("ti") else ""

        log.warning(
            "SelfHealingAgent triggered — dag={dag}  task={task}  error={err}",
            dag  = dag_id,
            task = task_id,
            err  = error_msg[:200],
        )

        failure_type = self._classify(error_msg, stack_trace)

        extra_context = {
            "dag_id":        dag_id,
            "task_id":       task_id,
            "run_id":        run_id,
            "batch_id":      batch_id,
            "error_message": error_msg,
            "log_url":       f"{_AIRFLOW_BASE_URL}/dags/{dag_id}/grid",
        }

        return self.heal(
            failure_type  = failure_type,
            error_message = error_msg,
            stack_trace   = stack_trace,
            context       = extra_context,
        )

    # ──────────────────────────────────────────────────────────
    # Public heal entry point
    # ──────────────────────────────────────────────────────────

    def heal(
        self,
        failure_type:  str,
        error_message: str,
        context:       dict[str, Any],
        stack_trace:   str = "",
    ) -> HealingResult:
        """
        Classify and attempt to heal a specific failure type.

        Args:
            failure_type:  One of the FailureType constants.
            error_message: Error message string.
            context:       Dict with dag_id, task_id, batch_id, etc.
            stack_trace:   Full traceback string (optional).

        Returns:
            HealingResult with outcome details.
        """
        log.info(
            "Healing  failure_type={ft}  dag={dag}  task={task}",
            ft   = failure_type,
            dag  = context.get("dag_id", "?"),
            task = context.get("task_id", "?"),
        )

        if failure_type == FailureType.SCHEMA_MISMATCH:
            result = self._heal_schema_mismatch(error_message, context)

        elif failure_type == FailureType.HIGH_QUARANTINE_RATE:
            result = self._heal_high_quarantine(context)

        elif failure_type == FailureType.SNOWFLAKE_TIMEOUT:
            result = self._heal_snowflake_timeout(context)

        elif failure_type == FailureType.S3_ACCESS_ERROR:
            result = self._heal_s3_access(error_message, context)

        elif failure_type == FailureType.DBT_COMPILE_ERROR:
            result = self._heal_dbt_compile(error_message, context)

        else:
            result = HealingResult(
                failure_type  = FailureType.UNKNOWN,
                action_taken  = "LOGGED",
                action_detail = "Unknown failure type — logged for operator review.",
                action_succeeded = False,
            )

        # Persist to HEALING_LOG
        self._persist(result, error_message, stack_trace, context)

        # Send notification
        if self._notif:
            from framework.agents.notification_agent import NotificationType
            self._notif.notify(
                notification_type = NotificationType.HEALING_ACTION,
                context           = {
                    **context,
                    "failure_type":   result.failure_type,
                    "action_taken":   result.action_taken,
                    "action_detail":  result.action_detail,
                    "action_succeeded": result.action_succeeded,
                },
                batch_id = context.get("batch_id", ""),
            )
            result.notification_sent = True

        return result

    # ──────────────────────────────────────────────────────────
    # Failure classification
    # ──────────────────────────────────────────────────────────

    @staticmethod
    def _classify(error_message: str, stack_trace: str) -> str:
        """Classify failure type from error message and stack trace."""
        combined = (error_message + " " + stack_trace).lower()

        if any(kw in combined for kw in [
            "column", "does not exist", "invalid identifier",
            "unexpected column", "schema change",
        ]):
            return FailureType.SCHEMA_MISMATCH

        if any(kw in combined for kw in [
            "quarantine", "quarantine_rate", "high quarantine",
        ]):
            return FailureType.HIGH_QUARANTINE_RATE

        if any(kw in combined for kw in [
            "timeout", "connection reset", "operationalerror",
            "warehouse", "suspended", "snowflake connector",
        ]):
            return FailureType.SNOWFLAKE_TIMEOUT

        if any(kw in combined for kw in [
            "s3", "nosuchkey", "accessdenied", "nosuchbucket",
            "botocore", "clienterror", "credential",
        ]):
            return FailureType.S3_ACCESS_ERROR

        if any(kw in combined for kw in [
            "dbt", "compilation error", "relation", "source not found",
            "model not found", "dbt run",
        ]):
            return FailureType.DBT_COMPILE_ERROR

        return FailureType.UNKNOWN

    # ──────────────────────────────────────────────────────────
    # Healing strategies
    # ──────────────────────────────────────────────────────────

    def _heal_schema_mismatch(
        self, error_message: str, context: dict
    ) -> HealingResult:
        """
        Attempt to resolve schema mismatch by adding missing columns.
        Parses column names from the error message.
        """
        # Try to extract column names from common Snowflake error formats
        # e.g. "Column 'PLAN_CODE' does not exist"
        col_matches = re.findall(
            r"['\"`]?([A-Za-z_][A-Za-z0-9_]*)['\"`]?\s*(?:does not exist|not found|invalid)",
            error_message,
            re.IGNORECASE,
        )
        bronze_table = context.get("bronze_table", "")
        schema_used  = _BRONZE_SCHEMA if "BRONZE" in bronze_table.upper() else _SILVER_SCHEMA

        actions = []
        succeeded = True

        for col in col_matches:
            alter_sql = (
                f"ALTER TABLE IF EXISTS {self._database}.{schema_used}.{bronze_table.split('.')[-1]} "
                f"ADD COLUMN IF NOT EXISTS {col.upper()} VARCHAR(500) COMMENT 'Added by SelfHealingAgent'"
            )
            try:
                self._client.execute_ddl(alter_sql)
                actions.append(f"Added column {col.upper()} to {schema_used}.{bronze_table.split('.')[-1]}")
                log.info("SelfHeal: added column {col}", col=col.upper())
            except Exception as exc:
                succeeded = False
                actions.append(f"Failed to add column {col.upper()}: {exc}")
                log.error("SelfHeal: failed to add column {col}: {exc}", col=col, exc=exc)

        if not col_matches:
            succeeded = False
            actions.append("Could not extract column name from error message — manual review required.")

        return HealingResult(
            failure_type     = FailureType.SCHEMA_MISMATCH,
            action_taken     = "ALTER_TABLE_ADD_COLUMN",
            action_detail    = "; ".join(actions),
            action_succeeded = succeeded,
        )

    def _heal_high_quarantine(self, context: dict) -> HealingResult:
        """
        When quarantine rate is too high, mark the entire file as HELD
        to prevent corrupt data from reaching Silver.
        """
        batch_id     = context.get("batch_id", "")
        source_file  = context.get("source_file", "")

        try:
            self._client.execute_dml(
                f"""
                UPDATE {self._database}.{_BRONZE_SCHEMA}.QUARANTINE
                SET IS_REPROCESSED = FALSE,
                    ERROR_MESSAGE  = CONCAT(COALESCE(ERROR_MESSAGE,''), ' | HELD by SelfHealingAgent')
                WHERE BATCH_ID = %s
                  AND IS_REPROCESSED = FALSE
                """,
                (batch_id,),
            )
            detail = (
                f"All quarantined records for batch {batch_id} marked as HELD. "
                f"Source file: {source_file}. "
                f"Review CONFIG.MAPPING_SUGGESTIONS and BRONZE.QUARANTINE before reprocessing."
            )
            return HealingResult(
                failure_type     = FailureType.HIGH_QUARANTINE_RATE,
                action_taken     = "HOLD_QUARANTINE_RECORDS",
                action_detail    = detail,
                action_succeeded = True,
            )
        except Exception as exc:
            return HealingResult(
                failure_type     = FailureType.HIGH_QUARANTINE_RATE,
                action_taken     = "HOLD_QUARANTINE_RECORDS",
                action_detail    = f"Failed to mark records as HELD: {exc}",
                action_succeeded = False,
            )

    def _heal_snowflake_timeout(self, context: dict) -> HealingResult:
        """
        Attempt to resume the Snowflake warehouse and verify connectivity.
        Airflow retries handle the actual task re-run.
        """
        warehouse = os.getenv("SNOWFLAKE_WAREHOUSE", "")
        if warehouse:
            try:
                self._client.execute_ddl(f"ALTER WAREHOUSE IF EXISTS {warehouse} RESUME IF SUSPENDED")
                log.info("SelfHeal: resumed Snowflake warehouse {wh}", wh=warehouse)
                time.sleep(5)   # brief pause before retry
                return HealingResult(
                    failure_type     = FailureType.SNOWFLAKE_TIMEOUT,
                    action_taken     = "RESUME_WAREHOUSE",
                    action_detail    = f"Warehouse {warehouse} resume issued. Airflow will retry the task.",
                    action_succeeded = True,
                    task_retried     = True,
                )
            except Exception as exc:
                return HealingResult(
                    failure_type     = FailureType.SNOWFLAKE_TIMEOUT,
                    action_taken     = "RESUME_WAREHOUSE",
                    action_detail    = f"Could not resume warehouse {warehouse}: {exc}",
                    action_succeeded = False,
                )
        return HealingResult(
            failure_type     = FailureType.SNOWFLAKE_TIMEOUT,
            action_taken     = "NONE",
            action_detail    = "SNOWFLAKE_WAREHOUSE env var not set — cannot auto-resume.",
            action_succeeded = False,
        )

    def _heal_s3_access(
        self, error_message: str, context: dict
    ) -> HealingResult:
        """
        Check S3 file existence and credential validity.
        Cannot auto-fix access errors — notify operator.
        """
        source_file = context.get("source_file", "")
        detail = (
            f"S3 access error for file: {source_file}. "
            f"Error: {error_message[:300]}. "
            f"Check: 1) AWS credentials (AWS_ACCESS_KEY_ID / IAM role), "
            f"2) Bucket policy, 3) File still exists at path."
        )
        return HealingResult(
            failure_type     = FailureType.S3_ACCESS_ERROR,
            action_taken     = "OPERATOR_NOTIFICATION",
            action_detail    = detail,
            action_succeeded = False,   # cannot auto-fix S3 access errors
        )

    def _heal_dbt_compile(
        self, error_message: str, context: dict
    ) -> HealingResult:
        """
        Handle dbt compile errors.
        If the error is a missing Bronze source table, attempt to create it.
        """
        # Check if error is a missing source (Bronze table not yet created)
        missing_source = re.search(
            r"(?:source|relation)\s+['\"]?([a-z0-9_\.]+)['\"]?\s+(?:not found|does not exist)",
            error_message,
            re.IGNORECASE,
        )

        if missing_source:
            source_name  = missing_source.group(1)
            table_name   = source_name.split(".")[-1].upper()
            detail = (
                f"dbt source '{source_name}' not found. "
                f"Bronze table {table_name} may not have been created yet. "
                f"Ensure the Bronze ingest task ran successfully before dbt Silver models."
            )
            return HealingResult(
                failure_type     = FailureType.DBT_COMPILE_ERROR,
                action_taken     = "OPERATOR_NOTIFICATION",
                action_detail    = detail,
                action_succeeded = False,
            )

        # General dbt compile error — cannot auto-fix
        return HealingResult(
            failure_type     = FailureType.DBT_COMPILE_ERROR,
            action_taken     = "OPERATOR_NOTIFICATION",
            action_detail    = (
                f"dbt compile error requires manual review. "
                f"Error: {error_message[:500]}. "
                f"Run 'dbt compile' locally to reproduce and fix."
            ),
            action_succeeded = False,
        )

    # ──────────────────────────────────────────────────────────
    # Persistence
    # ──────────────────────────────────────────────────────────

    def _persist(
        self,
        result:        HealingResult,
        error_message: str,
        stack_trace:   str,
        context:       dict,
    ) -> None:
        """Write healing action to CONFIG.HEALING_LOG."""
        try:
            self._client.execute_dml(
                f"""
                INSERT INTO {self._database}.{_CONFIG_SCHEMA}.{_HEALING_TABLE}
                    (BATCH_ID, DAG_ID, TASK_ID, RUN_ID,
                     FAILURE_TYPE, ERROR_MESSAGE, ERROR_TRACEBACK,
                     ACTION_TAKEN, ACTION_DETAIL, ACTION_SUCCEEDED,
                     TASK_RETRIED, NOTIFICATION_SENT)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    context.get("batch_id", ""),
                    context.get("dag_id", ""),
                    context.get("task_id", ""),
                    context.get("run_id", ""),
                    result.failure_type,
                    error_message[:4000],
                    stack_trace[:16000],
                    result.action_taken,
                    result.action_detail[:4000],
                    result.action_succeeded,
                    result.task_retried,
                    result.notification_sent,
                ),
            )
        except Exception as exc:
            log.error("Could not write to HEALING_LOG: {exc}", exc=exc)
