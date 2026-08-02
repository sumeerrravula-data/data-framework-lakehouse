"""
framework/silver/silver_loader.py

Orchestrates the Bronze → Silver transformation for all entities
detected in a Bronze load result.

Flow per entity:
  1. EntityResolver  — confirms target Silver table + column mappings
  2. SilverSchemaManager — CREATE or ALTER Silver table as needed
  3. dbt run --select <entity_model>  — executes the SQL transform
  4. Returns a SilverLoadResult with per-entity status

Why dbt for the actual data movement?
  dbt handles incremental logic, deduplication, type casting, and
  the mapping-driven SELECT via the generate_silver_select macro.
  Python only manages DDL and orchestration.

Usage:
    from framework.silver.silver_loader import SilverLoader

    loader  = SilverLoader(snowflake_client=client, mapping_engine=engine)
    results = loader.load(
        entity_names  = ["PLAN", "PLAN_SPONSOR"],
        bronze_tables = {"PLAN": "RAW_PLAN", "PLAN_SPONSOR": "RAW_PLAN_SPONSOR"},
        batch_id      = batch_id,
    )
"""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone

from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine
from framework.common.snowflake_client import SnowflakeClient
from framework.silver.entity_resolver import EntityResolution, EntityResolver
from framework.silver.schema_manager import SilverSchemaManager

log = get_logger(__name__)

_DBT_PROJECT_DIR  = os.getenv("DBT_PROJECT_DIR",  "./dbt")
_DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "./dbt")
_DBT_TARGET       = os.getenv("DBT_TARGET",       "dev")


# ──────────────────────────────────────────────────────────────
# Result containers
# ──────────────────────────────────────────────────────────────

@dataclass
class EntitySilverResult:
    """Outcome for a single entity's Silver load."""
    entity_name:          str
    silver_table:         str
    was_new_table:        bool
    schema_changed:       bool
    dbt_exit_code:        int
    dbt_model_name:       str
    unmapped_columns:     list[str]   = field(default_factory=list)
    error:                str | None  = None

    @property
    def success(self) -> bool:
        return self.dbt_exit_code == 0 and self.error is None


@dataclass
class SilverLoadResult:
    """Aggregated outcome of a Silver load run across all entities."""
    batch_id:       str
    entity_results: list[EntitySilverResult] = field(default_factory=list)
    load_timestamp: str = ""

    @property
    def success(self) -> bool:
        return all(r.success for r in self.entity_results)

    @property
    def failed_entities(self) -> list[str]:
        return [r.entity_name for r in self.entity_results if not r.success]

    @property
    def new_tables_created(self) -> list[str]:
        return [r.silver_table for r in self.entity_results if r.was_new_table]


# ──────────────────────────────────────────────────────────────
# SilverLoader
# ──────────────────────────────────────────────────────────────

class SilverLoader:
    """
    Orchestrates Silver layer loading for one or more entities.

    Args:
        snowflake_client: Active SnowflakeClient.
        mapping_engine:   MappingEngine for entity/column lookups.
        dry_run:          If True, skip dbt execution.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        mapping_engine: MappingEngine,
        dry_run: bool = False,
    ) -> None:
        self._client   = snowflake_client
        self._engine   = mapping_engine
        self._dry_run  = dry_run

        self._resolver = EntityResolver(
            snowflake_client = snowflake_client,
            mapping_engine   = mapping_engine,
        )
        self._schema_mgr = SilverSchemaManager(
            snowflake_client = snowflake_client,
            mapping_engine   = mapping_engine,
        )

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def load(
        self,
        entity_names: list[str],
        bronze_tables: dict[str, str],
        batch_id: str = "",
        columns_per_entity: dict[str, list[str]] | None = None,
    ) -> SilverLoadResult:
        """
        Run the Bronze → Silver pipeline for a set of entities.

        Args:
            entity_names:       List of entity names to process (e.g. ["PLAN"]).
            bronze_tables:      Map of entity_name → Bronze table name.
                                e.g. {"PLAN": "RAW_PLAN"}
            batch_id:           Pipeline run identifier.
            columns_per_entity: Optional map of entity → column list for
                                unmapped column detection. If omitted,
                                columns are fetched from Snowflake.

        Returns:
            SilverLoadResult with per-entity outcomes.
        """
        if not batch_id:
            batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"

        log.info(
            "SilverLoader.load  entities={entities}  batch={batch}  dry_run={dry}",
            entities = entity_names,
            batch    = batch_id,
            dry      = self._dry_run,
        )

        results: list[EntitySilverResult] = []

        for entity_name in entity_names:
            result = self._process_entity(
                entity_name         = entity_name,
                bronze_table        = bronze_tables.get(entity_name, f"RAW_{entity_name}"),
                columns             = (columns_per_entity or {}).get(entity_name, []),
                batch_id            = batch_id,
            )
            results.append(result)

        load_result = SilverLoadResult(
            batch_id       = batch_id,
            entity_results = results,
            load_timestamp = datetime.now(timezone.utc).isoformat(),
        )

        self._log_summary(load_result)
        return load_result

    # ──────────────────────────────────────────────────────────
    # Per-entity processing
    # ──────────────────────────────────────────────────────────

    def _process_entity(
        self,
        entity_name: str,
        bronze_table: str,
        columns: list[str],
        batch_id: str,
    ) -> EntitySilverResult:
        """Full Silver pipeline for one entity."""
        log.info(
            "Processing entity={entity}  bronze={bronze}",
            entity=entity_name,
            bronze=bronze_table,
        )

        # ── 1. Fetch columns from Snowflake if not supplied ───
        if not columns:
            columns = self._fetch_bronze_columns(bronze_table)

        # ── 2. Resolve entity → Silver target ─────────────────
        resolution = self._resolver.resolve_by_entity_name(
            bronze_table = bronze_table,
            entity_name  = entity_name,
            columns      = columns,
        )

        if resolution is None:
            msg = f"Entity '{entity_name}' not found in registry — skipping."
            log.error(msg)
            return EntitySilverResult(
                entity_name    = entity_name,
                silver_table   = "",
                was_new_table  = False,
                schema_changed = False,
                dbt_exit_code  = 1,
                dbt_model_name = entity_name.lower(),
                error          = msg,
            )

        was_new      = resolution.is_new_table

        # ── 3. Create / evolve Silver table ───────────────────
        schema_changed = self._schema_mgr.ensure_table(
            resolution = resolution,
            dry_run    = self._dry_run,
        )

        # ── 4. Run dbt Silver model ───────────────────────────
        model_name    = entity_name.lower()
        dbt_exit_code = self._run_dbt_model(model_name)

        return EntitySilverResult(
            entity_name    = entity_name,
            silver_table   = resolution.silver_table,
            was_new_table  = was_new,
            schema_changed = schema_changed,
            dbt_exit_code  = dbt_exit_code,
            dbt_model_name = model_name,
            unmapped_columns = resolution.unmapped_columns,
        )

    # ──────────────────────────────────────────────────────────
    # dbt runner
    # ──────────────────────────────────────────────────────────

    def _run_dbt_model(self, model_name: str) -> int:
        """
        Run a single dbt model by name.

        Args:
            model_name: dbt model name (e.g. "plan").

        Returns:
            dbt process exit code (0 = success).
        """
        if self._dry_run:
            log.info(
                "[DRY RUN] Would run: dbt run --select {model}",
                model=model_name,
            )
            return 0

        cmd = [
            "dbt", "run",
            "--select",       model_name,
            "--project-dir",  _DBT_PROJECT_DIR,
            "--profiles-dir", _DBT_PROFILES_DIR,
            "--target",       _DBT_TARGET,
        ]
        log.info("Running dbt: {cmd}", cmd=" ".join(cmd))
        result = subprocess.run(cmd, capture_output=False)

        if result.returncode != 0:
            log.error(
                "dbt run --select {model} failed (exit {code}).",
                model=model_name,
                code=result.returncode,
            )
        else:
            log.info(
                "dbt run --select {model} completed successfully.",
                model=model_name,
            )

        return result.returncode

    # ──────────────────────────────────────────────────────────
    # Helpers
    # ──────────────────────────────────────────────────────────

    def _fetch_bronze_columns(self, bronze_table: str) -> list[str]:
        """Fetch column names for a Bronze table from Snowflake."""
        try:
            rows = self._client.get_table_columns("BRONZE", bronze_table)
            cols = [r["COLUMN_NAME"] for r in rows]
            log.debug(
                "Fetched {n} columns from BRONZE.{table}",
                n=len(cols),
                table=bronze_table,
            )
            return cols
        except Exception as exc:
            log.warning(
                "Could not fetch columns for BRONZE.{table}: {exc}",
                table=bronze_table,
                exc=exc,
            )
            return []

    @staticmethod
    def _log_summary(result: SilverLoadResult) -> None:
        """Emit a structured summary log for the Silver load."""
        status = "SUCCESS" if result.success else "PARTIAL_FAILURE"
        log.info(
            "Silver load {status} | batch={batch} | "
            "entities={n} | new_tables={new} | failed={failed}",
            status  = status,
            batch   = result.batch_id,
            n       = len(result.entity_results),
            new     = result.new_tables_created or "none",
            failed  = result.failed_entities or "none",
        )
        for r in result.entity_results:
            icon = "OK" if r.success else "FAIL"
            log.info(
                "  [{icon}] {entity} → {table}  "
                "new={new}  schema_changed={changed}  "
                "unmapped_cols={unmapped}",
                icon    = icon,
                entity  = r.entity_name,
                table   = r.silver_table,
                new     = r.was_new_table,
                changed = r.schema_changed,
                unmapped = len(r.unmapped_columns),
            )
