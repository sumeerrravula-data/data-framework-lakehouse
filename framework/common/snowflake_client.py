"""
framework/common/snowflake_client.py

Thin wrapper around the Snowflake Python connector.
Provides:
  - A connection singleton (one per process)
  - execute_query()  — returns rows as a list of dicts
  - execute_ddl()    — fire-and-forget DDL (CREATE TABLE, etc.)
  - execute_dml()    — INSERT / UPDATE / DELETE with row-count return
  - copy_into()      — wraps COPY INTO for staged file loads
  - close()          — explicit teardown

All credentials are read from environment variables (never
passed as arguments) to keep secrets out of call sites.

Usage:
    from framework.common.snowflake_client import SnowflakeClient

    client = SnowflakeClient()
    rows = client.execute_query("SELECT CURRENT_VERSION()")
    client.close()
"""

import os
from typing import Any

try:
    import snowflake.connector
    from snowflake.connector import DictCursor
except ImportError:  # pragma: no cover — only hit in test envs without the package
    snowflake = None  # type: ignore[assignment]
    DictCursor = None  # type: ignore[assignment,misc]

from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from framework.common.logger import get_logger

log = get_logger(__name__)


class SnowflakeClientError(Exception):
    """Raised when a Snowflake operation fails."""


class SnowflakeClient:
    """
    Thread-safe Snowflake connector wrapper.

    Reads connection parameters from environment variables:
        SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
        SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE
    """

    def __init__(self) -> None:
        self._conn: snowflake.connector.SnowflakeConnection | None = None
        self._connect()

    # ──────────────────────────────────────────────────────────
    # Connection management
    # ──────────────────────────────────────────────────────────

    def _connect(self) -> None:
        """Establish the Snowflake connection."""
        required = [
            "SNOWFLAKE_ACCOUNT",
            "SNOWFLAKE_USER",
            "SNOWFLAKE_PASSWORD",
            "SNOWFLAKE_WAREHOUSE",
            "SNOWFLAKE_DATABASE",
        ]
        missing = [k for k in required if not os.getenv(k)]
        if missing:
            raise SnowflakeClientError(
                f"Missing required environment variables: {missing}"
            )

        log.info("Connecting to Snowflake account={account}",
                 account=os.getenv("SNOWFLAKE_ACCOUNT"))
        try:
            self._conn = snowflake.connector.connect(
                account=os.getenv("SNOWFLAKE_ACCOUNT"),
                user=os.getenv("SNOWFLAKE_USER"),
                password=os.getenv("SNOWFLAKE_PASSWORD"),
                role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
                warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
                database=os.getenv("SNOWFLAKE_DATABASE"),
                session_parameters={"QUERY_TAG": "lakehouse-framework"},
            )
            log.info("Snowflake connection established.")
        except Exception as exc:
            raise SnowflakeClientError(
                f"Failed to connect to Snowflake: {exc}"
            ) from exc

    def _ensure_connected(self) -> None:
        """Reconnect if the connection has been closed."""
        if self._conn is None or self._conn.is_closed():
            log.warning("Snowflake connection lost — reconnecting.")
            self._connect()

    def close(self) -> None:
        """Close the Snowflake connection."""
        if self._conn and not self._conn.is_closed():
            self._conn.close()
            log.info("Snowflake connection closed.")

    # ──────────────────────────────────────────────────────────
    # Query helpers
    # ──────────────────────────────────────────────────────────

    @retry(
        retry=retry_if_exception_type(Exception),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        stop=stop_after_attempt(3),
        reraise=True,
    )
    def execute_query(
        self,
        sql: str,
        params: tuple | None = None,
    ) -> list[dict[str, Any]]:
        """
        Execute a SELECT query and return all rows as a list of dicts.

        Args:
            sql:    SQL statement (use %s placeholders for params).
            params: Optional tuple of bind parameters.

        Returns:
            List of row dicts keyed by column name.
        """
        self._ensure_connected()
        log.debug("execute_query | sql={sql}", sql=sql.strip())
        try:
            with self._conn.cursor(DictCursor) as cur:
                cur.execute(sql, params)
                return cur.fetchall()
        except Exception as exc:
            raise SnowflakeClientError(
                f"Query failed: {exc}\nSQL: {sql}"
            ) from exc

    def execute_ddl(self, sql: str) -> None:
        """
        Execute a DDL statement (CREATE, ALTER, DROP).
        Does not return rows.

        Args:
            sql: DDL statement string.
        """
        self._ensure_connected()
        log.debug("execute_ddl | sql={sql}", sql=sql.strip())
        try:
            with self._conn.cursor() as cur:
                cur.execute(sql)
            log.info("DDL executed successfully.")
        except Exception as exc:
            raise SnowflakeClientError(
                f"DDL failed: {exc}\nSQL: {sql}"
            ) from exc

    def execute_dml(
        self,
        sql: str,
        params: tuple | None = None,
    ) -> int:
        """
        Execute a DML statement (INSERT, UPDATE, DELETE, MERGE).

        Args:
            sql:    DML statement (use %s placeholders).
            params: Optional tuple of bind parameters.

        Returns:
            Number of rows affected.
        """
        self._ensure_connected()
        log.debug("execute_dml | sql={sql}", sql=sql.strip())
        try:
            with self._conn.cursor() as cur:
                cur.execute(sql, params)
                row_count = cur.rowcount
            log.info("DML executed — rows_affected={rows}", rows=row_count)
            return row_count
        except Exception as exc:
            raise SnowflakeClientError(
                f"DML failed: {exc}\nSQL: {sql}"
            ) from exc

    def copy_into(
        self,
        target_table: str,
        stage_path: str,
        file_format_options: str = "TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '\"' SKIP_HEADER = 1",
        on_error: str = "CONTINUE",
    ) -> dict[str, Any]:
        """
        Execute a COPY INTO command to load staged files into a table.

        Args:
            target_table:        Fully-qualified table name.
            stage_path:          Stage path, e.g. @BRONZE.S3_STAGE/plan_data.csv
            file_format_options: Inline FILE FORMAT options string.
            on_error:            COPY INTO ON_ERROR behaviour (CONTINUE | ABORT_STATEMENT).

        Returns:
            Dict summarising rows loaded, rows rejected, etc.
        """
        self._ensure_connected()
        sql = f"""
            COPY INTO {target_table}
            FROM {stage_path}
            FILE_FORMAT = ({file_format_options})
            ON_ERROR = '{on_error}'
            PURGE = FALSE
        """
        log.info(
            "COPY INTO {table} FROM {stage}",
            table=target_table,
            stage=stage_path,
        )
        try:
            rows = self.execute_query(sql)
            summary = rows[0] if rows else {}
            log.info("COPY INTO complete — summary={summary}", summary=summary)
            return summary
        except Exception as exc:
            raise SnowflakeClientError(
                f"COPY INTO failed: {exc}\nSQL: {sql}"
            ) from exc

    def table_exists(self, schema: str, table_name: str) -> bool:
        """
        Check whether a table exists in the given schema.

        Args:
            schema:     Schema name (e.g. 'SILVER').
            table_name: Table name (e.g. 'PLAN').

        Returns:
            True if the table exists, False otherwise.
        """
        sql = """
            SELECT COUNT(*) AS CNT
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = %s
              AND TABLE_NAME   = %s
        """
        rows = self.execute_query(sql, (schema.upper(), table_name.upper()))
        return (rows[0]["CNT"] if rows else 0) > 0

    def get_table_columns(self, schema: str, table_name: str) -> list[dict[str, Any]]:
        """
        Return column metadata for an existing table.

        Args:
            schema:     Schema name.
            table_name: Table name.

        Returns:
            List of dicts with keys: COLUMN_NAME, DATA_TYPE, IS_NULLABLE, ORDINAL_POSITION.
        """
        sql = """
            SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, ORDINAL_POSITION
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s
              AND TABLE_NAME   = %s
            ORDER BY ORDINAL_POSITION
        """
        return self.execute_query(sql, (schema.upper(), table_name.upper()))
