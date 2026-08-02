"""
main.py

Lakehouse Framework — Orchestration Entry Point
================================================
Wires together the full medallion pipeline:

  S3 file  →  Bronze (Python)  →  Silver (dbt)  →  Gold (dbt)

Usage:
    # Process a specific S3 file (full pipeline)
    python main.py run --s3-path s3://my-bucket/incoming/plan_data.csv

    # Ingest only (Bronze)
    python main.py ingest --s3-path s3://my-bucket/incoming/plan_data.csv

    # Transform only (Silver + Gold via dbt)
    python main.py transform --target silver
    python main.py transform --target gold
    python main.py transform --target all

    # Seed CONFIG mapping tables from dbt seed CSVs
    python main.py seed

    # Validate environment + Snowflake connectivity
    python main.py validate

    # Suggest Gold model for an entity
    python main.py suggest-gold --entity PLAN

    # Dry-run (validate config + connectivity, no writes)
    python main.py run --s3-path s3://my-bucket/incoming/plan_data.csv --dry-run
"""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from datetime import datetime, timezone

import click
from dotenv import load_dotenv

# ── Load .env before any framework imports so env vars are available ──────────
load_dotenv()

from framework.common.logger import get_logger                          # noqa: E402
from framework.common.mapping_engine import MappingEngine               # noqa: E402
from framework.common.snowflake_client import SnowflakeClient           # noqa: E402

log = get_logger(__name__)

# ──────────────────────────────────────────────────────────────────────────────
# Constants
# ──────────────────────────────────────────────────────────────────────────────
DBT_PROJECT_DIR  = os.getenv("DBT_PROJECT_DIR",  "./dbt")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "./dbt")
DBT_TARGET       = os.getenv("DBT_TARGET",       "dev")
DRY_RUN_ENV      = os.getenv("DRY_RUN", "false").lower() == "true"


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _generate_batch_id() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    return f"batch_{ts}_{uuid.uuid4().hex[:8]}"


def _check_env() -> None:
    """Validate required environment variables before running."""
    required = [
        "SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE",
    ]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        click.echo(
            "\nERROR: Missing required environment variables:\n"
            + "\n".join(f"  • {k}" for k in missing)
            + "\n\nCopy .env.example to .env and fill in your credentials.\n",
            err=True,
        )
        sys.exit(1)


def _build_client_and_engine() -> tuple[SnowflakeClient, MappingEngine]:
    """Create a Snowflake client and mapping engine."""
    client = SnowflakeClient()
    engine = MappingEngine(snowflake_client=client)
    return client, engine


# ──────────────────────────────────────────────────────────────────────────────
# Pipeline steps
# ──────────────────────────────────────────────────────────────────────────────

def step_ingest(
    s3_path: str,
    batch_id: str,
    dry_run: bool,
) -> dict[str, list[str]]:
    """
    Step 1 — Read file(s) from S3 and load into Bronze.

    Returns:
        Dict mapping bronze_table → list of detected entity names.
        e.g. {"LAKEHOUSE_DB.BRONZE.RAW_PLAN": ["PLAN", "PLAN_SPONSOR"]}
    """
    log.info("=== STEP 1: INGEST ===  batch={batch}  dry_run={dry}",
             batch=batch_id, dry=dry_run)

    from framework.bronze.bronze_loader import BronzeLoader
    from framework.ingestion.s3_reader import S3Reader

    client, engine = _build_client_and_engine()
    reader  = S3Reader(s3_path)
    loader  = BronzeLoader(
        snowflake_client = client,
        mapping_engine   = engine,
    )

    # bronze_table → entities mapping (used by Silver step)
    table_entities: dict[str, list[str]] = {}

    for file_meta in reader.list_files():
        log.info("Processing: {file}", file=file_meta.s3_path)
        df = reader.read_file(file_meta)

        if df is None or df.empty:
            log.warning("Empty file — skipping: {file}", file=file_meta.s3_path)
            continue

        result = loader.load(
            df        = df,
            file_meta = file_meta,
            batch_id  = batch_id,
            dry_run   = dry_run,
        )

        if result.bronze_table:
            table_entities[result.bronze_table] = result.entities_detected

            # Log any suggested quarantine rules for operator review
            if result.suggested_rules:
                log.info(
                    "{n} quarantine rule suggestion(s) for {file} — "
                    "review config/quarantine_rules.yaml",
                    n    = len(result.suggested_rules),
                    file = file_meta.file_name,
                )

    client.close()
    log.info(
        "Ingest complete — {n} Bronze table(s) loaded.",
        n=len(table_entities),
    )
    return table_entities


def step_silver(
    table_entities: dict[str, list[str]],
    batch_id: str,
    dry_run: bool,
) -> list[str]:
    """
    Step 2 — Transform Bronze → Silver for all detected entities.

    Args:
        table_entities: Output of step_ingest() — table → entity list.
        batch_id:       Pipeline run identifier.
        dry_run:        If True, schema changes only — no dbt run.

    Returns:
        List of entity names successfully loaded into Silver.
    """
    log.info("=== STEP 2: SILVER ===  batch={batch}  dry_run={dry}",
             batch=batch_id, dry=dry_run)

    from framework.silver.silver_loader import SilverLoader

    client, engine = _build_client_and_engine()
    loader = SilverLoader(
        snowflake_client = client,
        mapping_engine   = engine,
        dry_run          = dry_run,
    )

    # Collect unique entities across all Bronze tables
    all_entities: list[str] = []
    bronze_map: dict[str, str] = {}   # entity → bronze table name (simple)

    for fq_table, entities in table_entities.items():
        simple_table = fq_table.split(".")[-1]      # RAW_PLAN
        for entity in entities:
            if entity not in all_entities:
                all_entities.append(entity)
            bronze_map[entity] = simple_table

    if not all_entities:
        log.warning("No entities detected in Bronze tables — skipping Silver.")
        client.close()
        return []

    result = loader.load(
        entity_names  = all_entities,
        bronze_tables = bronze_map,
        batch_id      = batch_id,
    )

    client.close()
    successful = [
        r.entity_name for r in result.entity_results if r.success
    ]
    log.info(
        "Silver step complete — {n}/{total} entities loaded.",
        n     = len(successful),
        total = len(all_entities),
    )
    return successful


def step_gold(
    silver_entities: list[str],
    batch_id: str,
    dry_run: bool,
    run_tests: bool = False,
) -> bool:
    """
    Step 3 — Trigger dbt Gold models for all Silver-loaded entities.

    Args:
        silver_entities: Entity names that completed Silver loading.
        batch_id:        Pipeline run identifier.
        dry_run:         If True, log what would run but don't execute.
        run_tests:       Run dbt tests scoped to tag:gold after loading.

    Returns:
        True if all Gold models succeeded.
    """
    log.info("=== STEP 3: GOLD ===  batch={batch}  dry_run={dry}",
             batch=batch_id, dry=dry_run)

    from framework.gold.gold_trigger import GoldTrigger

    _, engine = _build_client_and_engine()
    trigger = GoldTrigger(
        mapping_engine = engine,
        dry_run        = dry_run,
    )

    result = trigger.run(
        silver_entities = silver_entities,
        run_tests       = run_tests,
        batch_id        = batch_id,
    )
    return result.success


def step_transform_dbt(target: str = "all", dry_run: bool = False) -> bool:
    """
    Run dbt transform using tag selectors (used by the standalone
    `transform` CLI command, independent of a specific file ingest).
    """
    log.info("=== DBT TRANSFORM ===  target={target}", target=target)

    tag_map = {
        "silver": "--select tag:silver",
        "gold":   "--select tag:gold",
        "all":    "",
    }
    select_flag = tag_map.get(target, "")
    dbt_cmd     = "compile" if dry_run else "run"

    cmd = (
        f"dbt {dbt_cmd} {select_flag} "
        f"--project-dir {DBT_PROJECT_DIR} "
        f"--profiles-dir {DBT_PROFILES_DIR} "
        f"--target {DBT_TARGET}"
    ).split()

    log.info("Running: {cmd}", cmd=" ".join(cmd))
    proc = subprocess.run(cmd, capture_output=False)

    if proc.returncode != 0:
        log.error("dbt {cmd} failed (exit {code}).", cmd=dbt_cmd, code=proc.returncode)
        return False

    log.info("dbt {cmd} completed successfully.", cmd=dbt_cmd)
    return True


def step_dbt_test() -> bool:
    """Run dbt tests against all Silver and Gold models."""
    log.info("=== DBT TESTS ===")
    cmd = (
        f"dbt test "
        f"--project-dir {DBT_PROJECT_DIR} "
        f"--profiles-dir {DBT_PROFILES_DIR} "
        f"--target {DBT_TARGET}"
    ).split()
    proc = subprocess.run(cmd, capture_output=False)
    if proc.returncode != 0:
        log.warning("dbt test reported failures.")
        return False
    log.info("All dbt tests passed.")
    return True


def step_seed() -> bool:
    """Seed CONFIG schema mapping tables from dbt seed CSVs."""
    log.info("=== SEEDING CONFIG TABLES ===")
    cmd = (
        f"dbt seed "
        f"--project-dir {DBT_PROJECT_DIR} "
        f"--profiles-dir {DBT_PROFILES_DIR} "
        f"--target {DBT_TARGET}"
    ).split()
    proc = subprocess.run(cmd, capture_output=False)
    if proc.returncode != 0:
        log.error("dbt seed failed (exit {code}).", code=proc.returncode)
        return False
    log.info("dbt seed complete — CONFIG tables are up to date.")
    return True


# ──────────────────────────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────────────────────────

@click.group()
def cli():
    """Lakehouse Framework — Medallion pipeline orchestrator (Bronze → Silver → Gold)."""


@cli.command()
@click.option("--s3-path", required=True,
              help="S3 URI of the file or prefix to ingest.")
@click.option("--dry-run", is_flag=True, default=DRY_RUN_ENV,
              help="Validate only — no Snowflake writes.")
def ingest(s3_path: str, dry_run: bool):
    """Read file(s) from S3 and load into the Bronze layer only."""
    _check_env()
    batch_id = _generate_batch_id()
    log.info("Bronze ingest started — batch={batch}", batch=batch_id)
    step_ingest(s3_path, batch_id, dry_run)


@cli.command()
@click.option("--target", default="all",
              type=click.Choice(["silver", "gold", "all"]), show_default=True,
              help="Which layer(s) to transform.")
@click.option("--dry-run", is_flag=True, default=DRY_RUN_ENV,
              help="dbt compile only — no execution.")
def transform(target: str, dry_run: bool):
    """Run dbt Silver and/or Gold transformations (tag-based, no file ingest)."""
    _check_env()
    ok = step_transform_dbt(target=target, dry_run=dry_run)
    sys.exit(0 if ok else 1)


@cli.command()
@click.option("--s3-path", required=True,
              help="S3 URI of the file or prefix to process.")
@click.option("--skip-tests", is_flag=True, default=False,
              help="Skip dbt tests after Gold load.")
@click.option("--dry-run", is_flag=True, default=DRY_RUN_ENV,
              help="Validate only — no Snowflake writes.")
def run(s3_path: str, skip_tests: bool, dry_run: bool):
    """
    Run the full medallion pipeline end-to-end:

    S3 → Bronze (ingest) → Silver (entity-targeted dbt) → Gold (dbt) → Tests
    """
    _check_env()
    batch_id   = _generate_batch_id()
    start_time = datetime.now(timezone.utc)

    log.info(
        "Full pipeline started — batch={batch}  dry_run={dry}",
        batch=batch_id, dry=dry_run,
    )

    # ── 1. Bronze ─────────────────────────────────────────────
    table_entities = step_ingest(s3_path, batch_id, dry_run)
    if not table_entities:
        log.warning("No Bronze tables populated — pipeline complete with no data.")
        sys.exit(0)

    # ── 2. Silver ─────────────────────────────────────────────
    silver_entities = step_silver(table_entities, batch_id, dry_run)
    if not silver_entities:
        log.warning("No Silver entities loaded — skipping Gold.")
        sys.exit(0)

    # ── 3. Gold ───────────────────────────────────────────────
    gold_ok = step_gold(
        silver_entities = silver_entities,
        batch_id        = batch_id,
        dry_run         = dry_run,
        run_tests       = not skip_tests,
    )
    if not gold_ok:
        log.error("Gold step reported failures — review dbt logs.")
        sys.exit(1)

    elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
    log.info(
        "Pipeline complete — batch={batch}  elapsed={secs:.1f}s",
        batch=batch_id, secs=elapsed,
    )


@cli.command()
def seed():
    """Seed Snowflake CONFIG schema mapping tables from dbt seed CSVs."""
    _check_env()
    sys.exit(0 if step_seed() else 1)


@cli.command()
def validate():
    """Validate environment variables and Snowflake + dbt connectivity."""
    _check_env()
    log.info("Validating Snowflake connectivity...")
    try:
        client = SnowflakeClient()
        rows   = client.execute_query("SELECT CURRENT_VERSION() AS VER")
        client.close()
        ver = rows[0]["VER"] if rows else "unknown"
        click.echo(f"\nSnowflake connection OK — version: {ver}\n")
    except Exception as exc:
        click.echo(f"\nERROR: Snowflake connection failed:\n  {exc}\n", err=True)
        sys.exit(1)

    cmd = (
        f"dbt debug "
        f"--project-dir {DBT_PROJECT_DIR} "
        f"--profiles-dir {DBT_PROFILES_DIR}"
    ).split()
    sys.exit(subprocess.run(cmd, capture_output=False).returncode)


@cli.command("suggest-gold")
@click.option("--entity", required=True,
              help="Entity name to suggest a Gold model for (e.g. PLAN).")
def suggest_gold(entity: str):
    """
    Suggest a Gold data model and dbt stub for a given entity.
    Reads from silver_to_gold_mapping config.
    """
    _check_env()
    from framework.gold.gold_trigger import GoldTrigger

    client, engine = _build_client_and_engine()
    trigger = GoldTrigger(mapping_engine=engine)
    suggestion = trigger.suggest_gold_model(
        entity_name      = entity.upper(),
        snowflake_client = client,
    )
    client.close()

    click.echo(f"\n=== Gold Model Suggestion for {entity.upper()} ===\n")
    click.echo(f"Gold tables:  {suggestion['gold_tables']}")
    click.echo(f"Mappings:     {len(suggestion.get('mappings', []))} column(s) mapped\n")
    if "note" in suggestion:
        click.echo(f"NOTE: {suggestion['note']}\n")
    click.echo("--- dbt model template ---")
    click.echo(suggestion["dbt_model_template"])


# ──────────────────────────────────────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    cli()
