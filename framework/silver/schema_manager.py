"""
framework/silver/schema_manager.py

DDL management for the Silver layer.

Responsibilities:
  1. Create a Silver table from the bronze_to_silver_mapping config
     when a new entity is encountered for the first time
  2. Evolve an existing Silver table when new mapped columns are
     added to the mapping config (ALTER TABLE ADD COLUMN — additive only)
  3. Generate a dbt model stub (SQL file) for any newly created
     Silver table so the dbt project stays in sync
  4. Never drop or retype existing Silver columns — that breaks
     downstream Gold models and BI tools

Silver columns always carry:
  - All mapped business columns (from BRONZE_TO_SILVER_MAPPING)
  - Four framework audit columns (SILVER_ID, SOURCE_FILE,
    BRONZE_INGEST_TIMESTAMP, SILVER_LOAD_TIMESTAMP)

Usage:
    from framework.silver.schema_manager import SilverSchemaManager

    mgr = SilverSchemaManager(snowflake_client=client, mapping_engine=engine)
    mgr.ensure_table(resolution=resolution)          # create or evolve
    ddl = mgr.generate_ddl_preview(resolution)       # preview without executing
"""

from __future__ import annotations

import os
from pathlib import Path

from framework.common.logger import get_logger
from framework.common.mapping_engine import ColumnMapping, MappingEngine
from framework.common.snowflake_client import SnowflakeClient
from framework.silver.entity_resolver import EntityResolution

log = get_logger(__name__)

_DATABASE      = "LAKEHOUSE_DB"
_SILVER_SCHEMA = "SILVER"
_DBT_MODELS_DIR = Path(os.getenv("DBT_PROJECT_DIR", "./dbt")) / "models" / "silver"

# Framework audit columns appended to every Silver table
_AUDIT_COLUMNS: list[tuple[str, str, str]] = [
    # (column_name, snowflake_type, comment)
    ("SILVER_ID",               "VARCHAR(64)       NOT NULL", "MD5 hash of Bronze ingest ID"),
    ("SOURCE_FILE",             "VARCHAR(1000)",              "S3 path of originating file"),
    ("BRONZE_INGEST_TIMESTAMP", "TIMESTAMP_NTZ",              "When row landed in Bronze"),
    ("SILVER_LOAD_TIMESTAMP",   "TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()", "When row was loaded into Silver"),
]
_AUDIT_COLUMN_NAMES = {c[0] for c in _AUDIT_COLUMNS}


class SilverSchemaManagerError(Exception):
    """Raised when Silver DDL operations fail."""


class SilverSchemaManager:
    """
    Manages DDL for Silver (curated) layer tables in Snowflake.

    Args:
        snowflake_client: Active SnowflakeClient.
        mapping_engine:   MappingEngine for column mapping lookups.
        database:         Snowflake database name.
        schema:           Silver schema name.
        dbt_models_dir:   Path to dbt/models/silver/ for stub generation.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        mapping_engine: MappingEngine,
        database: str       = _DATABASE,
        schema: str         = _SILVER_SCHEMA,
        dbt_models_dir: Path = _DBT_MODELS_DIR,
    ) -> None:
        self._client      = snowflake_client
        self._engine      = mapping_engine
        self._db          = database.upper()
        self._schema      = schema.upper()
        self._dbt_dir     = dbt_models_dir

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def ensure_table(
        self,
        resolution: EntityResolution,
        dry_run: bool = False,
    ) -> bool:
        """
        Create the Silver table if it doesn't exist, or evolve it
        by adding any newly mapped columns.

        Args:
            resolution: EntityResolution from EntityResolver.
            dry_run:    Log DDL but don't execute.

        Returns:
            True if a CREATE or ALTER was performed (schema changed).
        """
        if resolution.silver_table_exists:
            return self._evolve_table(resolution, dry_run)
        else:
            self._create_table(resolution, dry_run)
            if not dry_run:
                self._generate_dbt_model_stub(resolution)
            return True

    def generate_ddl_preview(self, resolution: EntityResolution) -> str:
        """
        Return the CREATE TABLE DDL string without executing.

        Args:
            resolution: EntityResolution with column mappings.

        Returns:
            DDL string for review.
        """
        col_defs = self._build_column_definitions(resolution.column_mappings)
        return (
            f"-- Auto-generated Silver DDL for entity: {resolution.entity_name}\n"
            f"-- Target: {resolution.silver_table}\n\n"
            f"CREATE TABLE IF NOT EXISTS {resolution.silver_table} (\n"
            + col_defs
            + "\n);"
        )

    # ──────────────────────────────────────────────────────────
    # DDL operations
    # ──────────────────────────────────────────────────────────

    def _create_table(
        self,
        resolution: EntityResolution,
        dry_run: bool,
    ) -> None:
        """Issue CREATE TABLE for a new Silver entity table."""
        col_defs = self._build_column_definitions(resolution.column_mappings)
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {resolution.silver_table} (\n"
            + col_defs
            + "\n);"
        )
        log.info(
            "Creating Silver table: {table}  entity={entity}",
            table  = resolution.silver_table,
            entity = resolution.entity_name,
        )
        log.debug("CREATE DDL:\n{ddl}", ddl=ddl)

        if dry_run:
            log.info("[DRY RUN] Would execute:\n{ddl}", ddl=ddl)
            return

        self._client.execute_ddl(ddl)
        log.info("Silver table created: {table}", table=resolution.silver_table)

    def _evolve_table(
        self,
        resolution: EntityResolution,
        dry_run: bool,
    ) -> bool:
        """
        Add any new mapped columns to an existing Silver table.
        Returns True if any columns were added.
        """
        existing = self._client.get_table_columns(
            self._schema, resolution.silver_table_simple
        )
        existing_names = {r["COLUMN_NAME"].upper() for r in existing}

        new_mappings = [
            m for m in resolution.column_mappings
            if m.target_column.upper() not in existing_names
            and m.target_column.upper() not in _AUDIT_COLUMN_NAMES
        ]

        if not new_mappings:
            log.info(
                "Silver table {table} is current — no new columns to add.",
                table=resolution.silver_table,
            )
            return False

        log.info(
            "Evolving Silver table {table} — adding {n} new column(s): {cols}",
            table = resolution.silver_table,
            n     = len(new_mappings),
            cols  = [m.target_column for m in new_mappings],
        )

        for mapping in new_mappings:
            nullable  = "" if not mapping.is_nullable else ""
            not_null  = " NOT NULL" if not mapping.is_nullable else ""
            alter_ddl = (
                f"ALTER TABLE {resolution.silver_table} "
                f"ADD COLUMN {mapping.target_column.upper()} "
                f"{mapping.target_data_type}{not_null};"
            )
            log.debug("ALTER DDL: {ddl}", ddl=alter_ddl)

            if dry_run:
                log.info("[DRY RUN] Would execute: {ddl}", ddl=alter_ddl)
                continue

            self._client.execute_ddl(alter_ddl)

        log.info(
            "Silver schema evolution complete — {n} column(s) added to {table}.",
            n     = len(new_mappings),
            table = resolution.silver_table,
        )
        return True

    # ──────────────────────────────────────────────────────────
    # DDL builder
    # ──────────────────────────────────────────────────────────

    def _build_column_definitions(
        self, mappings: list[ColumnMapping]
    ) -> str:
        """
        Build CREATE TABLE column block from mapping config.
        Business columns first, then audit columns.
        """
        lines: list[str] = []

        for m in mappings:
            not_null = " NOT NULL" if not m.is_nullable else ""
            lines.append(
                f"    {m.target_column.upper():40s} {m.target_data_type}{not_null}"
            )

        # Audit columns
        for col_name, col_type, comment in _AUDIT_COLUMNS:
            lines.append(
                f"    {col_name:40s} {col_type:<50s} -- {comment}"
            )

        return ",\n".join(lines)

    # ──────────────────────────────────────────────────────────
    # dbt model stub generator
    # ──────────────────────────────────────────────────────────

    def _generate_dbt_model_stub(self, resolution: EntityResolution) -> None:
        """
        Write a dbt Silver model stub (.sql file) for a newly created
        Silver table. The stub uses the generate_silver_select macro
        so it is immediately mapping-driven.

        Only writes the file if it doesn't already exist — never
        overwrites a model that has been manually customised.
        """
        entity_lower = resolution.entity_name.lower()
        model_path   = self._dbt_dir / f"{entity_lower}.sql"

        if model_path.exists():
            log.info(
                "dbt model already exists for {entity} — skipping stub generation.",
                entity=resolution.entity_name,
            )
            return

        bronze_source_table = f"raw_{entity_lower}"
        stub = f"""\
{{{{
    config(
        materialized     = 'incremental',
        unique_key       = '{resolution.entity_config.primary_key.upper() if resolution.entity_config else "ID"}',
        on_schema_change = 'append_new_columns',
        tags             = ['silver', '{entity_lower}']
    )
}}}}

/*
  Silver model: {resolution.entity_name}
  Auto-generated by SilverSchemaManager.
  Source: BRONZE.{bronze_source_table.upper()}
  Transformation: driven by bronze_to_silver_mapping seed via generate_silver_select macro.
*/

{{{{ generate_silver_select(
    entity_name  = '{resolution.entity_name}',
    source_table = source('bronze', '{bronze_source_table}')
) }}}}

{{% if is_incremental() %}}
WHERE _ingest_timestamp > (SELECT MAX(BRONZE_INGEST_TIMESTAMP) FROM {{{{ this }}}})
{{% endif %}}
"""
        self._dbt_dir.mkdir(parents=True, exist_ok=True)
        model_path.write_text(stub)
        log.info(
            "dbt Silver model stub created: {path}",
            path=str(model_path),
        )
