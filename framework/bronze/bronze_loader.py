"""
framework/bronze/bronze_loader.py

Orchestrates the full Bronze ingestion pipeline for a single file:

  1. Parse schema from the raw DataFrame          (FileParser)
  2. Detect business entities from column headers  (MappingEngine)
  3. Ensure Bronze table exists / evolve schema    (BronzeTableManager)
  4. Apply quarantine rules                        (QuarantineEngine)
  5. Inject framework metadata columns
  6. Write clean rows  → Bronze RAW table          (Snowflake write_pandas)
  7. Write failed rows → BRONZE.QUARANTINE table
  8. Return a BronzeLoadResult with full audit trail

Design decisions:
  - Uses Snowflake write_pandas (Arrow-based bulk insert) rather than
    COPY INTO for in-memory DataFrames — avoids needing a stage for
    small-to-medium files and simplifies the flow.
  - For very large files (> CHUNK_SIZE rows) the DataFrame is written
    in chunks to avoid memory pressure.
  - All Bronze data is written as VARCHAR strings. Type enforcement is
    Silver's responsibility.

Usage:
    from framework.bronze.bronze_loader import BronzeLoader

    loader = BronzeLoader(snowflake_client=client, mapping_engine=engine)
    result = loader.load(df=df, file_meta=file_meta, batch_id=batch_id)
    print(result.summary)
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from snowflake.connector.pandas_tools import write_pandas

from framework.bronze.quarantine_engine import QuarantineEngine, QuarantineResult
from framework.bronze.table_manager import BronzeTableManager
from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine, EntityConfig
from framework.common.snowflake_client import SnowflakeClient
from framework.ingestion.file_parser import FileParser
from framework.ingestion.s3_reader import FileMetadata

log = get_logger(__name__)

# Rows per write_pandas chunk
_CHUNK_SIZE = 50_000

# Quarantine table — always in BRONZE schema
_QUARANTINE_TABLE = "QUARANTINE"
_BRONZE_SCHEMA    = "BRONZE"
_DATABASE         = "LAKEHOUSE_DB"


# ──────────────────────────────────────────────────────────────
# Result container
# ──────────────────────────────────────────────────────────────

@dataclass
class BronzeLoadResult:
    """Full audit record for a single Bronze load operation."""
    batch_id:         str
    source_file:      str
    bronze_table:     str                        # Fully-qualified table name
    entities_detected: list[str]                 # Entity names found in file
    rows_total:       int
    rows_loaded:      int
    rows_quarantined: int
    quarantine_rate:  float
    schema_evolved:   bool                       # True if new columns were added
    suggested_rules:  list[dict]                 # Rule suggestions from FileParser
    quarantine_summary: dict[str, Any] = field(default_factory=dict)
    load_timestamp:   str = ""
    dry_run:          bool = False

    @property
    def success(self) -> bool:
        return self.rows_loaded > 0 or self.dry_run


# ──────────────────────────────────────────────────────────────
# BronzeLoader
# ──────────────────────────────────────────────────────────────

class BronzeLoader:
    """
    Orchestrates reading → quarantine → write for the Bronze layer.

    Args:
        snowflake_client: Active SnowflakeClient.
        mapping_engine:   MappingEngine for entity detection and rules.
        database:         Snowflake database (default LAKEHOUSE_DB).
        schema:           Bronze schema name (default BRONZE).
        chunk_size:       Max rows per write_pandas call.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        mapping_engine: MappingEngine,
        database: str   = _DATABASE,
        schema: str     = _BRONZE_SCHEMA,
        chunk_size: int = _CHUNK_SIZE,
    ) -> None:
        self._client      = snowflake_client
        self._engine      = mapping_engine
        self._database    = database.upper()
        self._schema      = schema.upper()
        self._chunk_size  = chunk_size

        self._parser      = FileParser()
        self._table_mgr   = BronzeTableManager(
            snowflake_client = snowflake_client,
            database         = database,
            schema           = schema,
        )
        self._quarantine  = QuarantineEngine(mapping_engine=mapping_engine)

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def load(
        self,
        df: pd.DataFrame,
        file_meta: FileMetadata,
        batch_id: str   = "",
        dry_run: bool   = False,
    ) -> BronzeLoadResult:
        """
        Execute the full Bronze load pipeline for one file.

        Args:
            df:        Raw DataFrame (all-string) from S3Reader.
            file_meta: FileMetadata for the source file.
            batch_id:  Pipeline run identifier.
            dry_run:   If True, validate and log only — no Snowflake writes.

        Returns:
            BronzeLoadResult with full audit details.
        """
        if not batch_id:
            batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"

        log.info(
            "BronzeLoader.load  file={file}  rows={rows}  batch={batch}  dry_run={dry}",
            file=file_meta.file_name,
            rows=len(df),
            batch=batch_id,
            dry=dry_run,
        )

        # ── Step 1: Schema inference ──────────────────────────
        parsed_schema = self._parser.infer_schema(
            df          = df,
            table_name  = file_meta.file_name,
            source_file = file_meta.s3_path,
        )

        # ── Step 2: Entity detection ──────────────────────────
        entities: list[EntityConfig] = self._engine.detect_entities(list(df.columns))
        entity_names  = [e.name for e in entities]
        # Use the top-scoring entity for table naming (or None)
        primary_entity = entity_names[0] if entity_names else None

        log.info(
            "Entities detected: {entities}  primary={primary}",
            entities=entity_names or ["NONE"],
            primary=primary_entity or "NONE",
        )

        # ── Step 3: Rule suggestions ──────────────────────────
        suggested_rules = self._parser.suggest_quarantine_rules(
            schema      = parsed_schema,
            entity_name = primary_entity or "UNKNOWN",
        )
        if suggested_rules:
            log.info(
                "Suggested {n} new quarantine rule(s) — review config/quarantine_rules.yaml",
                n=len(suggested_rules),
            )
            for r in suggested_rules:
                log.info(
                    "  → [SUGGESTED] entity={entity}  col={col}  "
                    "type={rule_type}  msg={error_message}",
                    **r,
                )

        # ── Step 4: Ensure Bronze table ───────────────────────
        # Capture existing columns before ensure_table to detect schema evolution
        table_name_simple = self._table_mgr.derive_table_name(
            file_meta.file_name, primary_entity
        )
        cols_before = (
            self._table_mgr.get_table_columns(table_name_simple)
            if self._client.table_exists(self._schema, table_name_simple)
            else set()
        )

        fq_table = self._table_mgr.ensure_table(
            parsed_schema = parsed_schema,
            entity_name   = primary_entity,
            dry_run       = dry_run,
        )

        cols_after    = (
            self._table_mgr.get_table_columns(table_name_simple)
            if not dry_run
            else set()
        )
        schema_evolved = bool(cols_after - cols_before)

        # ── Step 5: Quarantine ────────────────────────────────
        qresult: QuarantineResult = self._quarantine.apply(
            df          = df,
            entity_name = primary_entity or "UNKNOWN",
            source_file = file_meta.s3_path,
            batch_id    = batch_id,
        )

        # ── Step 6: Inject framework metadata ─────────────────
        clean_df = self._inject_metadata(
            df          = qresult.clean_df,
            source_file = file_meta.s3_path,
            batch_id    = batch_id,
            quarantined = False,
        )
        quarantine_df_enriched = self._inject_metadata(
            df          = qresult.quarantine_df,
            source_file = file_meta.s3_path,
            batch_id    = batch_id,
            quarantined = True,
        )

        # ── Step 7: Write to Snowflake ────────────────────────
        rows_loaded      = 0
        rows_quarantined = 0

        if not dry_run:
            if not clean_df.empty:
                rows_loaded = self._write_to_snowflake(
                    df         = clean_df,
                    table_name = table_name_simple,
                )

            if not quarantine_df_enriched.empty:
                rows_quarantined = self._write_quarantine(
                    df         = quarantine_df_enriched,
                    source_file = file_meta.s3_path,
                    entity_name = primary_entity or "UNKNOWN",
                    bronze_table = fq_table,
                    batch_id    = batch_id,
                    qresult     = qresult,
                )
        else:
            rows_loaded      = len(clean_df)
            rows_quarantined = len(quarantine_df_enriched)
            log.info(
                "[DRY RUN] Would load {n} clean rows → {table}",
                n=rows_loaded,
                table=fq_table,
            )
            if rows_quarantined:
                log.info(
                    "[DRY RUN] Would quarantine {n} rows → {db}.{schema}.{tbl}",
                    n=rows_quarantined,
                    db=self._database,
                    schema=self._schema,
                    tbl=_QUARANTINE_TABLE,
                )

        result = BronzeLoadResult(
            batch_id           = batch_id,
            source_file        = file_meta.s3_path,
            bronze_table       = fq_table,
            entities_detected  = entity_names,
            rows_total         = len(df),
            rows_loaded        = rows_loaded,
            rows_quarantined   = rows_quarantined,
            quarantine_rate    = qresult.quarantine_rate,
            schema_evolved     = schema_evolved,
            suggested_rules    = suggested_rules,
            quarantine_summary = qresult.summary,
            load_timestamp     = datetime.now(timezone.utc).isoformat(),
            dry_run            = dry_run,
        )

        self._log_result(result)
        return result

    # ──────────────────────────────────────────────────────────
    # Internal helpers
    # ──────────────────────────────────────────────────────────

    @staticmethod
    def _inject_metadata(
        df: pd.DataFrame,
        source_file: str,
        batch_id: str,
        quarantined: bool,
    ) -> pd.DataFrame:
        """
        Add framework metadata columns to the DataFrame before writing.
        A unique UUID is generated per row.
        """
        if df.empty:
            return df

        out = df.copy()
        now = datetime.now(timezone.utc).isoformat()

        out["_INGEST_ID"]        = [str(uuid.uuid4()) for _ in range(len(out))]
        out["_SOURCE_FILE"]      = source_file
        out["_INGEST_TIMESTAMP"] = now
        out["_BATCH_ID"]         = batch_id
        out["_IS_QUARANTINED"]   = quarantined

        # Normalise all column names to upper-case for Snowflake
        out.columns = [c.upper() for c in out.columns]
        return out

    def _write_to_snowflake(
        self,
        df: pd.DataFrame,
        table_name: str,
    ) -> int:
        """
        Bulk-write a DataFrame to a Snowflake table using write_pandas.
        Writes in chunks of _CHUNK_SIZE to manage memory.

        Returns:
            Total rows successfully written.
        """
        total_written = 0
        num_chunks    = (len(df) // self._chunk_size) + 1

        for i, start in enumerate(range(0, len(df), self._chunk_size)):
            chunk = df.iloc[start : start + self._chunk_size]
            log.info(
                "Writing chunk {i}/{total}  rows={rows}  → {db}.{schema}.{table}",
                i        = i + 1,
                total    = num_chunks,
                rows     = len(chunk),
                db       = self._database,
                schema   = self._schema,
                table    = table_name,
            )
            success, nchunks, nrows, _ = write_pandas(
                conn            = self._client._conn,
                df              = chunk,
                table_name      = table_name,
                database        = self._database,
                schema          = self._schema,
                auto_create_table = False,
                overwrite       = False,
                quote_identifiers = False,
            )
            if not success:
                log.error(
                    "write_pandas failed for chunk {i} of {table}.",
                    i=i + 1,
                    table=table_name,
                )
            else:
                total_written += nrows

        log.info(
            "Write complete — {rows} rows → {db}.{schema}.{table}",
            rows  = total_written,
            db    = self._database,
            schema = self._schema,
            table = table_name,
        )
        return total_written

    def _write_quarantine(
        self,
        df: pd.DataFrame,
        source_file: str,
        entity_name: str,
        bronze_table: str,
        batch_id: str,
        qresult: QuarantineResult,
    ) -> int:
        """
        Write quarantined rows to the BRONZE.QUARANTINE side-table.
        Each row is stored as a JSON VARIANT alongside failure metadata.

        Returns:
            Number of rows written to the quarantine table.
        """
        if df.empty:
            return 0

        log.info(
            "Writing {n} quarantined rows → {db}.{schema}.{tbl}",
            n      = len(df),
            db     = self._database,
            schema = self._schema,
            tbl    = _QUARANTINE_TABLE,
        )

        rows_written = 0
        for _, row in df.iterrows():
            reason = row.get("_QUARANTINE_REASON", "")
            # Find matching rule ID from the reason string if present
            rule_id = None
            if reason and reason.startswith("Rule "):
                try:
                    rule_id = int(reason.split(":")[0].replace("Rule ", "").strip())
                except ValueError:
                    pass

            # Build raw_record JSON — exclude framework meta columns
            meta_cols  = {
                "_INGEST_ID", "_SOURCE_FILE", "_INGEST_TIMESTAMP",
                "_BATCH_ID", "_IS_QUARANTINED", "_QUARANTINE_REASON",
            }
            raw_record = {
                k: str(v)
                for k, v in row.items()
                if k.upper() not in meta_cols
            }

            sql = f"""
                INSERT INTO {self._database}.{self._schema}.{_QUARANTINE_TABLE}
                    (SOURCE_FILE, ENTITY_NAME, BRONZE_TABLE, RAW_RECORD,
                     FAILED_RULE_ID, ERROR_MESSAGE, SEVERITY, BATCH_ID)
                SELECT
                    %s, %s, %s,
                    PARSE_JSON(%s),
                    %s, %s, 'ERROR', %s
            """
            import json
            self._client.execute_dml(
                sql,
                (
                    source_file,
                    entity_name,
                    bronze_table,
                    json.dumps(raw_record),
                    rule_id,
                    reason,
                    batch_id,
                ),
            )
            rows_written += 1

        log.info(
            "Quarantine write complete — {n} rows → {db}.{schema}.{tbl}",
            n      = rows_written,
            db     = self._database,
            schema = self._schema,
            tbl    = _QUARANTINE_TABLE,
        )
        return rows_written

    @staticmethod
    def _log_result(result: BronzeLoadResult) -> None:
        """Emit a structured summary log line for the load operation."""
        status = "DRY_RUN" if result.dry_run else ("SUCCESS" if result.success else "FAILED")
        log.info(
            "Bronze load {status} | "
            "file={file} | "
            "table={table} | "
            "entities={entities} | "
            "total={total} | "
            "loaded={loaded} | "
            "quarantined={quar} | "
            "rate={rate:.1%} | "
            "schema_evolved={evolved} | "
            "batch={batch}",
            status   = status,
            file     = result.source_file,
            table    = result.bronze_table,
            entities = result.entities_detected or ["UNKNOWN"],
            total    = result.rows_total,
            loaded   = result.rows_loaded,
            quar     = result.rows_quarantined,
            rate     = result.quarantine_rate,
            evolved  = result.schema_evolved,
            batch    = result.batch_id,
        )
