"""
framework/gold/gold_trigger.py

Triggers dbt Gold layer models after Silver completes.

Responsibilities:
  1. Determine which Gold models need to run based on which
     Silver entities were loaded (entity → Gold model mapping)
  2. Run dbt models via subprocess for each relevant Gold model
  3. Optionally run dbt tests after Gold materialisation
  4. Return a GoldTriggerResult with per-model outcomes

The Gold data model is suggested/driven by the silver_to_gold_mapping
config table. Adding a new Silver entity and its Gold mappings to that
table automatically activates the correct Gold dbt model here.

Usage:
    from framework.gold.gold_trigger import GoldTrigger

    trigger = GoldTrigger()
    result  = trigger.run(
        silver_entities = ["PLAN", "PLAN_SPONSOR", "ASSET"],
        run_tests       = True,
    )
    print(result.success)
"""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone

from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)

_DBT_PROJECT_DIR  = os.getenv("DBT_PROJECT_DIR",  "./dbt")
_DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "./dbt")
_DBT_TARGET       = os.getenv("DBT_TARGET",       "dev")

# Mapping of Silver entity → Gold dbt model names that depend on it.
# Extend this as new Gold models are added to dbt/models/gold/.
_ENTITY_TO_GOLD_MODELS: dict[str, list[str]] = {
    "PLAN":         ["dim_plan",         "fact_plan_performance"],
    "PLAN_SPONSOR": ["dim_plan_sponsor", "fact_plan_performance"],
    "ASSET":        ["dim_asset",        "fact_plan_performance"],
}


# ──────────────────────────────────────────────────────────────
# Result containers
# ──────────────────────────────────────────────────────────────

@dataclass
class ModelRunResult:
    """Outcome for a single dbt Gold model run."""
    model_name:    str
    dbt_exit_code: int
    error:         str | None = None

    @property
    def success(self) -> bool:
        return self.dbt_exit_code == 0 and self.error is None


@dataclass
class GoldTriggerResult:
    """Aggregated outcome of a Gold trigger run."""
    batch_id:       str
    model_results:  list[ModelRunResult] = field(default_factory=list)
    tests_passed:   bool | None          = None    # None if tests were skipped
    load_timestamp: str = ""

    @property
    def success(self) -> bool:
        models_ok = all(r.success for r in self.model_results)
        tests_ok  = self.tests_passed is not False
        return models_ok and tests_ok

    @property
    def failed_models(self) -> list[str]:
        return [r.model_name for r in self.model_results if not r.success]


# ──────────────────────────────────────────────────────────────
# GoldTrigger
# ──────────────────────────────────────────────────────────────

class GoldTrigger:
    """
    Triggers dbt Gold models based on which Silver entities were loaded.

    Args:
        mapping_engine:  Optional MappingEngine — used to look up
                         silver_to_gold_mapping for dynamic routing.
                         Falls back to _ENTITY_TO_GOLD_MODELS if None.
        dry_run:         If True, log what would run but don't execute.
    """

    def __init__(
        self,
        mapping_engine: MappingEngine | None = None,
        dry_run: bool = False,
    ) -> None:
        self._engine   = mapping_engine
        self._dry_run  = dry_run

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def run(
        self,
        silver_entities: list[str],
        run_tests: bool = False,
        batch_id: str = "",
    ) -> GoldTriggerResult:
        """
        Run all Gold models that depend on the given Silver entities.

        Args:
            silver_entities: List of entity names loaded into Silver.
            run_tests:       If True, run dbt tests after Gold models.
            batch_id:        Pipeline run identifier.

        Returns:
            GoldTriggerResult with per-model outcomes.
        """
        if not batch_id:
            batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"

        gold_models = self._resolve_gold_models(silver_entities)

        log.info(
            "GoldTrigger.run  silver_entities={entities}  "
            "gold_models={models}  batch={batch}  dry_run={dry}",
            entities = silver_entities,
            models   = gold_models,
            batch    = batch_id,
            dry      = self._dry_run,
        )

        if not gold_models:
            log.warning(
                "No Gold models resolved for entities {e} — nothing to run.",
                e=silver_entities,
            )
            return GoldTriggerResult(
                batch_id       = batch_id,
                load_timestamp = datetime.now(timezone.utc).isoformat(),
            )

        # Run models — deduplicated, stable order
        model_results: list[ModelRunResult] = []
        seen: set[str] = set()

        for model in gold_models:
            if model in seen:
                continue
            seen.add(model)
            result = self._run_model(model)
            model_results.append(result)

        # Optionally run dbt tests scoped to gold tag
        tests_passed: bool | None = None
        if run_tests and not self._dry_run:
            tests_passed = self._run_tests()

        trigger_result = GoldTriggerResult(
            batch_id       = batch_id,
            model_results  = model_results,
            tests_passed   = tests_passed,
            load_timestamp = datetime.now(timezone.utc).isoformat(),
        )

        self._log_summary(trigger_result)
        return trigger_result

    def suggest_gold_model(
        self,
        entity_name: str,
        snowflake_client: SnowflakeClient | None = None,
    ) -> dict:
        """
        Suggest a Gold data model for a new entity based on its
        Silver table structure.

        Uses the silver_to_gold_mapping to determine which Gold
        tables the entity feeds into. If no mappings exist, returns
        a template suggestion.

        Args:
            entity_name:      Entity name to suggest a Gold model for.
            snowflake_client: Optional client for live Silver schema lookup.

        Returns:
            Dict with suggested Gold table names, column mappings, and
            a dbt model template string.
        """
        s2g_mappings = (
            self._engine.get_silver_to_gold_mappings(entity_name)
            if self._engine
            else []
        )

        if s2g_mappings:
            gold_tables = list({m.gold_table for m in s2g_mappings})
            suggestion = {
                "entity":      entity_name,
                "gold_tables": gold_tables,
                "mappings":    [
                    {
                        "silver_column":  m.silver_column,
                        "gold_table":     m.gold_table,
                        "gold_column":    m.gold_column,
                        "aggregation":    m.aggregation_rule,
                    }
                    for m in s2g_mappings
                ],
                "dbt_model_template": self._build_dim_template(entity_name),
            }
        else:
            # No mappings — provide a blank template
            entity_lower = entity_name.lower()
            suggestion = {
                "entity":      entity_name,
                "gold_tables": [f"LAKEHOUSE_DB.GOLD.DIM_{entity_name}"],
                "mappings":    [],
                "note":        (
                    f"No silver_to_gold_mapping entries found for {entity_name}. "
                    f"Add entries to config/mapping_tables/silver_to_gold.yaml "
                    f"and re-run `dbt seed` to enable Gold loading."
                ),
                "dbt_model_template": self._build_dim_template(entity_name),
            }

        log.info(
            "Gold model suggestion for {entity}: {tables}",
            entity = entity_name,
            tables = suggestion["gold_tables"],
        )
        return suggestion

    # ──────────────────────────────────────────────────────────
    # Internal helpers
    # ──────────────────────────────────────────────────────────

    def _resolve_gold_models(self, silver_entities: list[str]) -> list[str]:
        """
        Determine which Gold dbt models to run for the given entities.

        Preference order:
          1. silver_to_gold_mapping table (via MappingEngine) — derives
             Gold table names and converts them to dbt model names
          2. Hard-coded _ENTITY_TO_GOLD_MODELS fallback
        """
        models: list[str] = []

        if self._engine:
            for entity in silver_entities:
                mappings = self._engine.get_silver_to_gold_mappings(entity)
                for m in mappings:
                    # Convert "LAKEHOUSE_DB.GOLD.DIM_PLAN" → "dim_plan"
                    model_name = m.gold_table.split(".")[-1].lower()
                    if model_name not in models:
                        models.append(model_name)
        else:
            for entity in silver_entities:
                for model in _ENTITY_TO_GOLD_MODELS.get(entity.upper(), []):
                    if model not in models:
                        models.append(model)

        return models

    def _run_model(self, model_name: str) -> ModelRunResult:
        """Run a single dbt Gold model."""
        if self._dry_run:
            log.info("[DRY RUN] Would run: dbt run --select {model}", model=model_name)
            return ModelRunResult(model_name=model_name, dbt_exit_code=0)

        cmd = [
            "dbt", "run",
            "--select",       model_name,
            "--project-dir",  _DBT_PROJECT_DIR,
            "--profiles-dir", _DBT_PROFILES_DIR,
            "--target",       _DBT_TARGET,
        ]
        log.info("Running dbt: {cmd}", cmd=" ".join(cmd))
        proc = subprocess.run(cmd, capture_output=False)

        if proc.returncode != 0:
            log.error(
                "dbt Gold model {model} failed (exit {code}).",
                model=model_name,
                code=proc.returncode,
            )
        else:
            log.info("dbt Gold model {model} completed.", model=model_name)

        return ModelRunResult(
            model_name    = model_name,
            dbt_exit_code = proc.returncode,
        )

    def _run_tests(self) -> bool:
        """Run dbt tests scoped to the gold tag."""
        cmd = [
            "dbt", "test",
            "--select",       "tag:gold",
            "--project-dir",  _DBT_PROJECT_DIR,
            "--profiles-dir", _DBT_PROFILES_DIR,
            "--target",       _DBT_TARGET,
        ]
        log.info("Running dbt tests: {cmd}", cmd=" ".join(cmd))
        proc = subprocess.run(cmd, capture_output=False)
        passed = proc.returncode == 0
        if passed:
            log.info("All Gold dbt tests passed.")
        else:
            log.warning("Gold dbt tests reported failures — review dbt logs.")
        return passed

    @staticmethod
    def _build_dim_template(entity_name: str) -> str:
        """Generate a dbt Gold dimension model template string."""
        entity_lower = entity_name.lower()
        gold_table   = f"LAKEHOUSE_DB.GOLD.DIM_{entity_name.upper()}"
        return f"""\
{{{{
    config(
        materialized = 'table',
        tags         = ['gold', 'dimension', '{entity_lower}']
    )
}}}}

/*
  Gold model: DIM_{entity_name.upper()}
  Source: SILVER.{entity_name.upper()}
  Type: SCD Type 1 (latest record wins)
  Auto-suggested by GoldTrigger.suggest_gold_model()
*/

{{{{ generate_gold_select(
    entity_name = '{entity_name.upper()}',
    gold_table  = '{gold_table}'
) }}}}
FROM {{{{ ref('{entity_lower}') }}}}
WHERE <PRIMARY_KEY_COLUMN> IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY <PRIMARY_KEY_COLUMN>
    ORDER BY BRONZE_INGEST_TIMESTAMP DESC
) = 1
"""

    @staticmethod
    def _log_summary(result: GoldTriggerResult) -> None:
        """Emit structured summary log for the Gold trigger run."""
        status = "SUCCESS" if result.success else "PARTIAL_FAILURE"
        log.info(
            "Gold trigger {status} | batch={batch} | "
            "models={n} | failed={failed} | tests={tests}",
            status = status,
            batch  = result.batch_id,
            n      = len(result.model_results),
            failed = result.failed_models or "none",
            tests  = (
                "PASSED" if result.tests_passed is True
                else "FAILED" if result.tests_passed is False
                else "SKIPPED"
            ),
        )
        for r in result.model_results:
            icon = "OK" if r.success else "FAIL"
            log.info(
                "  [{icon}] {model}  exit_code={code}",
                icon  = icon,
                model = r.model_name,
                code  = r.dbt_exit_code,
            )
