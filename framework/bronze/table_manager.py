"""
framework/bronze/table_manager.py

Auto-DDL management for Bronze layer tables.

Responsibilities:
  1. Create a Bronze table from a ParsedSchema if it doesn't exist
  2. Evolve an existing Bronze table when new columns appear in the
     incoming file (ALTER TABLE ADD COLUMN — never drops columns)
  3. Always injects framework metadata columns (_ingest_id,
     _source_file, _ingest_timestamp, _batch_id, _is_quarantined)
  4. Derive a deterministic Bronze table name from the source file
     and detected entities

Design principle: Bronze tables are append-only and additive.
Columns are never removed or retyped — that is Silver's job.

Usage:
    from framework.bronze.table_manager import BronzeTableManager

    mgr = BronzeTableManager(snowflake_client=client)
    table_name = mgr.ensure_table(schema=parsed_schema, entity_name="PLAN")
"""

from __future__ import annotations

import re
from pathlib import PurePosixPath

from framework.common.logger import get_logger
from framework.common.snowflake_client import SnowflakeClient
from framework.ingestion.file_parser import ColumnSchema, ParsedSchema

log = get_logger(__name__)

# ──────────────────────────────────────────────────────────────
# Framework metadata columns injected into every Bronze table
# ──────────────────────────────────────────────────────────────
_FRAMEWORK_COLUMNS: list[tuple[str, str, str]] = [
    # (column_name, snowflake_type, comment)
    ("_ingest_id",        "VARCHAR(36)",       "UUID assigned per row at ingest time"),
    ("_source_file",      "VARCHAR(1000)",     "S3 path of the originating file"),
    ("_ingest_timestamp", "TIMESTAMP_NTZ",     "UTC timestamp when row was loaded"),
    ("_batch_id",         "VARCHAR(100)",      "Pipeline batch run identifier"),
    ("_is_quarantined",   "BOOLEAN DEFAULT FALSE", "TRUE if row failed a quarantine check"),
]

_FRAMEWORK_COLUMN_NAMES = {c[0] for c in _FRAMEWORK_COLUMNS}

# Snowflake schema that holds all Bronze tables
_BRONZE_SCHEMA = "BRONZE"
_DATABASE      = "LAKEHOUSE_DB"


class BronzeTableManagerError(Exception):
    """Raised when Bronze DDL operations fail."""


class BronzeTableManager:
    """
    Manages DDL for Bronze (RAW) layer tables in Snowflake.

    Args:
        snowflake_client: An active SnowflakeClient instance.
        database:         Snowflake database name (default: LAKEHOUSE_DB).
        schema:           Snowflake schema for Bronze tables (default: BRONZE).
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        database: str = _DATABASE,
        schema: str   = _BRONZE_SCHEMA,
    ) -> None:
        self._client   = snowflake_client
        self._database = database.upper()
        self._schema   = schema.upper()

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def derive_table_name(
        self,
        file_name: str,
        entity_name: str | None = None,
    ) -> str:
        """
        Derive a deterministic Bronze table name.

        Priority:
          1. If entity_name is supplied → RAW_<ENTITY_NAME>
          2. Otherwise → RAW_<stem_of_file_name>  (sanitised)

        Args:
            file_name:   Base name of the source file (e.g. plan_data.csv).
            entity_name: Detected entity (e.g. PLAN). Optional.

        Returns:
            Upper-cased table name string, e.g. "RAW_PLAN".
        """
        if entity_name:
            cleaned = re.sub(r"[^A-Za-z0-9_]", "_", entity_name).upper()
            cleaned = re.sub(r"_+", "_", cleaned).strip("_")
            return f"RAW_{cleaned}"

        stem    = PurePosixPath(file_name).stem
        cleaned = re.sub(r"[^A-Za-z0-9_]", "_", stem).upper()
        cleaned = re.sub(r"_+", "_", cleaned).strip("_")
        return f"RAW_{cleaned}"

    def ensure_table(
        self,
        parsed_schema: ParsedSchema,
        entity_name: str | None = None,
        dry_run: bool = False,
    ) -> str:
        """
        Create the Bronze table if it doesn't exist, or evolve it
        by adding any new columns present in parsed_schema.

        Args:
            parsed_schema: Schema inferred by FileParser.
            entity_name:   Optional entity name for table naming.
            dry_run:       If True, log DDL but don't execute it.

        Returns:
            Fully-qualified table name, e.g.
            LAKEHOUSE_DB.BRONZE.RAW_PLAN
        """
        table_name = self.derive_table_name(
            parsed_schema.source_file or parsed_schema.table_name,
            entity_name,
        )
        fq_table = f"{self._database}.{self._schema}.{table_name}"

        exists = self._client.table_exists(self._schema, table_name)

        if not exists:
            log.info("Bronze table {t} does not exist — creating.", t=fq_table)
            self._create_table(table_name, parsed_schema, dry_run)
        else:
            log.info("Bronze table {t} exists — checking for new columns.", t=fq_table)
            self._evolve_table(table_name, parsed_schema, dry_run)

        return fq_table

    def get_table_columns(self, table_name: str) -> set[str]:
        """
        Return the existing column names for a Bronze table.

        Args:
            table_name: Unqualified table name (e.g. RAW_PLAN).

        Returns:
            Set of upper-cased column names.
        """
        rows = self._client.get_table_columns(self._schema, table_name)
        return {r["COLUMN_NAME"].upper() for r in rows}

    # ──────────────────────────────────────────────────────────
    # DDL builders
    # ──────────────────────────────────────────────────────────

    def _create_table(
        self,
        table_name: str,
        schema: ParsedSchema,
        dry_run: bool,
    ) -> None:
        """Issue CREATE TABLE DDL for a new Bronze table."""
        col_defs = self._build_column_definitions(schema.columns)
        ddl = (
            f"CREATE TABLE IF NOT EXISTS "
            f"{self._database}.{self._schema}.{table_name} (\n"
            + col_defs
            + "\n);"
        )
        log.debug("CREATE DDL:\n{ddl}", ddl=ddl)

        if dry_run:
            log.info("[DRY RUN] Would execute:\n{ddl}", ddl=ddl)
            return

        self._client.execute_ddl(ddl)
        log.info("Created Bronze table: {db}.{schema}.{table}",
                 db=self._database, schema=self._schema, table=table_name)

    def _evolve_table(
        self,
        table_name: str,
        schema: ParsedSchema,
        dry_run: bool,
    ) -> None:
        """
        Add new columns to an existing Bronze table.
        Existing columns are never dropped or retyped.
        """
        existing_cols = self.get_table_columns(table_name)
        new_columns   = [
            col for col in schema.columns
            if col.column_name.upper() not in existing_cols
            and col.column_name.upper() not in _FRAMEWORK_COLUMN_NAMES
        ]

        if not new_columns:
            log.info("No new columns to add to {table}.", table=table_name)
            return

        log.info(
            "Adding {n} new column(s) to {table}: {cols}",
            n=len(new_columns),
            table=table_name,
            cols=[c.column_name for c in new_columns],
        )

        for col in new_columns:
            nullable = "" if col.is_nullable else " NOT NULL"
            alter_ddl = (
                f"ALTER TABLE {self._database}.{self._schema}.{table_name} "
                f"ADD COLUMN {col.column_name.upper()} {col.snowflake_type}{nullable};"
            )
            log.debug("ALTER DDL: {ddl}", ddl=alter_ddl)

            if dry_run:
                log.info("[DRY RUN] Would execute: {ddl}", ddl=alter_ddl)
                continue

            self._client.execute_ddl(alter_ddl)

        log.info(
            "Schema evolution complete for {table} — {n} column(s) added.",
            table=table_name,
            n=len(new_columns),
        )

    def _build_column_definitions(self, user_columns: list[ColumnSchema]) -> str:
        """
        Build the full column definition block for CREATE TABLE,
        combining user data columns with framework metadata columns.

        User columns come first; framework columns are appended.
        """
        lines: list[str] = []

        # User-defined columns from the source file
        for col in user_columns:
            nullable = "" if not col.is_nullable else ""
            not_null = " NOT NULL" if not col.is_nullable else ""
            lines.append(
                f"    {col.column_name.upper():40s} {col.snowflake_type}{not_null}"
            )

        # Framework metadata columns
        for col_name, col_type, comment in _FRAMEWORK_COLUMNS:
            lines.append(
                f"    {col_name.upper():40s} {col_type:<30s} -- {comment}"
            )

        return ",\n".join(lines)

    # ──────────────────────────────────────────────────────────
    # Utility
    # ──────────────────────────────────────────────────────────

    def generate_ddl_preview(
        self,
        parsed_schema: ParsedSchema,
        entity_name: str | None = None,
    ) -> str:
        """
        Return the CREATE TABLE DDL string without executing it.
        Useful for review before applying.

        Args:
            parsed_schema: Schema from FileParser.
            entity_name:   Optional entity name for table naming.

        Returns:
            DDL string.
        """
        table_name = self.derive_table_name(
            parsed_schema.source_file or parsed_schema.table_name,
            entity_name,
        )
        col_defs = self._build_column_definitions(parsed_schema.columns)
        return (
            f"-- Auto-generated DDL for Bronze table\n"
            f"-- Source: {parsed_schema.source_file}\n"
            f"-- Rows sampled: {parsed_schema.row_count}\n\n"
            f"CREATE TABLE IF NOT EXISTS "
            f"{self._database}.{self._schema}.{table_name} (\n"
            + col_defs
            + "\n);"
        )
