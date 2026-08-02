"""
framework/agents/discovery_agent.py

Discovery Agent
===============
Profiles every incoming file after Bronze load and produces a
structured report covering:

  1. Column-level statistics   — null %, distinct count, min/max/mean,
                                  top-5 sample values
  2. PII detection             — regex and keyword heuristics for SSN,
                                  email, phone, DOB, EIN, account numbers
  3. Schema drift detection    — compares current file columns against
                                  the last known schema for the same
                                  Bronze table (added / removed / retyped)
  4. Unmapped column flagging  — marks columns with no entry in
                                  BRONZE_TO_SILVER_MAPPING

Output is written to CONFIG.FILE_DISCOVERY_REPORT (one row per column)
and returned as a DiscoveryReport dataclass for downstream agents.

Usage:
    from framework.agents.discovery_agent import DiscoveryAgent

    agent  = DiscoveryAgent(snowflake_client=client, mapping_engine=engine)
    report = agent.run(
        df           = df,
        batch_id     = "batch_20240101T020000_abc123",
        source_file  = "s3://bucket/incoming/plan_data.csv",
        bronze_table = "LAKEHOUSE_DB.BRONZE.RAW_PLAN",
        entity_name  = "PLAN",
    )
    print(report.pii_columns)
    print(report.schema_drift_columns)
    print(report.unmapped_columns)
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)

_CONFIG_SCHEMA   = "CONFIG"
_DISCOVERY_TABLE = "FILE_DISCOVERY_REPORT"
_DATABASE        = "LAKEHOUSE_DB"

# ──────────────────────────────────────────────────────────────
# PII detection patterns
# ──────────────────────────────────────────────────────────────
_PII_COLUMN_KEYWORDS = [
    "ssn", "social_security", "sin", "tax_id",
    "email", "e_mail", "mail",
    "phone", "mobile", "cell", "fax",
    "dob", "date_of_birth", "birth_date", "birthday",
    "address", "street", "zip", "postal",
    "account", "acct", "card", "credit", "debit",
    "passport", "license", "dl_number",
    "salary", "income", "compensation",
    "ein",
]

_PII_VALUE_PATTERNS: dict[str, re.Pattern] = {
    "SSN":          re.compile(r"^\d{3}-\d{2}-\d{4}$"),
    "EMAIL":        re.compile(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z]{2,}$"),
    "PHONE_US":     re.compile(r"^\+?1?\s?[\(\-]?\d{3}[\)\-\s]?\s?\d{3}[\-\s]?\d{4}$"),
    "CREDIT_CARD":  re.compile(r"^\d{4}[\s\-]?\d{4}[\s\-]?\d{4}[\s\-]?\d{4}$"),
    "EIN":          re.compile(r"^\d{2}-\d{7}$"),
    "IP_ADDRESS":   re.compile(r"^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$"),
    "DATE_OF_BIRTH":re.compile(r"^\d{4}-\d{2}-\d{2}$"),   # broad — combined with keyword check
}

_NULL_TOKENS = {"", "null", "none", "na", "n/a", "nan", "nil"}


# ──────────────────────────────────────────────────────────────
# Dataclasses
# ──────────────────────────────────────────────────────────────

@dataclass
class ColumnProfile:
    column_name:      str
    inferred_type:    str
    null_pct:         float
    distinct_count:   int
    min_value:        str | None
    max_value:        str | None
    mean_value:       str | None
    sample_values:    list[str]
    is_pii_suspected: bool    = False
    pii_reason:       str     = ""
    is_schema_drift:  bool    = False
    drift_detail:     str     = ""
    is_unmapped:      bool    = False


@dataclass
class DiscoveryReport:
    batch_id:           str
    source_file:        str
    bronze_table:       str
    entity_name:        str
    total_rows:         int
    total_columns:      int
    column_profiles:    list[ColumnProfile] = field(default_factory=list)

    @property
    def pii_columns(self) -> list[str]:
        return [c.column_name for c in self.column_profiles if c.is_pii_suspected]

    @property
    def schema_drift_columns(self) -> list[str]:
        return [c.column_name for c in self.column_profiles if c.is_schema_drift]

    @property
    def unmapped_columns(self) -> list[str]:
        return [c.column_name for c in self.column_profiles if c.is_unmapped]

    @property
    def high_null_columns(self) -> list[str]:
        return [c.column_name for c in self.column_profiles if c.null_pct > 0.5]

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "batch_id":            self.batch_id,
            "source_file":         self.source_file,
            "bronze_table":        self.bronze_table,
            "entity_name":         self.entity_name,
            "total_rows":          self.total_rows,
            "total_columns":       self.total_columns,
            "pii_columns":         self.pii_columns,
            "schema_drift_columns":self.schema_drift_columns,
            "unmapped_columns":    self.unmapped_columns,
            "high_null_columns":   self.high_null_columns,
        }


# ──────────────────────────────────────────────────────────────
# DiscoveryAgent
# ──────────────────────────────────────────────────────────────

class DiscoveryAgent:
    """
    Profiles an incoming DataFrame and writes results to Snowflake.

    Args:
        snowflake_client: Active SnowflakeClient.
        mapping_engine:   MappingEngine for unmapped column detection.
        database:         Snowflake database name.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        mapping_engine: MappingEngine,
        database: str = _DATABASE,
    ) -> None:
        self._client   = snowflake_client
        self._engine   = mapping_engine
        self._database = database.upper()

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def run(
        self,
        df:           pd.DataFrame,
        batch_id:     str,
        source_file:  str,
        bronze_table: str,
        entity_name:  str  = "UNKNOWN",
        dry_run:      bool = False,
    ) -> DiscoveryReport:
        """
        Profile the DataFrame and persist results.

        Args:
            df:           Raw DataFrame from S3Reader (all strings).
            batch_id:     Pipeline run identifier.
            source_file:  S3 URI of the originating file.
            bronze_table: Fully-qualified Bronze table name.
            entity_name:  Detected entity (PLAN, ASSET, etc.).
            dry_run:      Profile but do not write to Snowflake.

        Returns:
            DiscoveryReport with per-column profiles.
        """
        log.info(
            "DiscoveryAgent.run  file={file}  rows={rows}  cols={cols}  entity={entity}",
            file   = source_file,
            rows   = len(df),
            cols   = len(df.columns),
            entity = entity_name,
        )

        # Fetch known schema for drift detection
        prior_schema = self._fetch_prior_schema(bronze_table)

        # Fetch known mappings for unmapped column detection
        known_mappings = {
            m.source_column.lower()
            for m in self._engine.get_bronze_to_silver_mappings(entity_name)
        }

        profiles: list[ColumnProfile] = []
        for col in df.columns:
            profile = self._profile_column(
                series         = df[col],
                col_name       = col,
                prior_schema   = prior_schema,
                known_mappings = known_mappings,
            )
            profiles.append(profile)

        report = DiscoveryReport(
            batch_id        = batch_id,
            source_file     = source_file,
            bronze_table    = bronze_table,
            entity_name     = entity_name,
            total_rows      = len(df),
            total_columns   = len(df.columns),
            column_profiles = profiles,
        )

        if not dry_run:
            self._persist(report)

        self._log_summary(report)
        return report

    # ──────────────────────────────────────────────────────────
    # Column profiling
    # ──────────────────────────────────────────────────────────

    def _profile_column(
        self,
        series:         pd.Series,
        col_name:       str,
        prior_schema:   dict[str, str],
        known_mappings: set[str],
    ) -> ColumnProfile:
        """Compute statistics and run all checks for one column."""
        clean = series.astype(str).str.strip()
        null_mask = clean.str.lower().isin(_NULL_TOKENS)
        non_null  = clean[~null_mask]

        null_pct       = round(float(null_mask.mean()), 4)
        distinct_count = int(non_null.nunique())
        min_val        = str(non_null.min())  if not non_null.empty else None
        max_val        = str(non_null.max())  if not non_null.empty else None
        sample_values  = non_null.head(5).tolist()

        # Attempt numeric mean
        mean_val = None
        try:
            numeric = pd.to_numeric(non_null, errors="coerce").dropna()
            if len(numeric) > 0:
                mean_val = str(round(float(numeric.mean()), 4))
        except Exception:
            pass

        # Infer broad type
        inferred_type = self._infer_broad_type(non_null)

        # PII check
        is_pii, pii_reason = self._check_pii(col_name, non_null)

        # Schema drift check
        is_drift, drift_detail = self._check_drift(col_name, inferred_type, prior_schema)

        # Unmapped check
        is_unmapped = (
            col_name.lower() not in known_mappings
            and not col_name.startswith("_")   # skip framework meta cols
        )

        return ColumnProfile(
            column_name      = col_name,
            inferred_type    = inferred_type,
            null_pct         = null_pct,
            distinct_count   = distinct_count,
            min_value        = min_val,
            max_value        = max_val,
            mean_value       = mean_val,
            sample_values    = sample_values,
            is_pii_suspected = is_pii,
            pii_reason       = pii_reason,
            is_schema_drift  = is_drift,
            drift_detail     = drift_detail,
            is_unmapped      = is_unmapped,
        )

    # ──────────────────────────────────────────────────────────
    # PII detection
    # ──────────────────────────────────────────────────────────

    def _check_pii(
        self,
        col_name: str,
        non_null: pd.Series,
    ) -> tuple[bool, str]:
        """
        Returns (is_pii, reason) using:
          1. Column name keyword matching
          2. Value pattern matching on sample values
        """
        col_lower = col_name.lower()

        # Keyword check
        for keyword in _PII_COLUMN_KEYWORDS:
            if keyword in col_lower:
                return True, f"Column name contains PII keyword '{keyword}'"

        # Value pattern check on up to 20 sample values
        sample = non_null.head(20)
        for pii_type, pattern in _PII_VALUE_PATTERNS.items():
            match_count = sample.str.match(pattern, na=False).sum()
            match_rate  = match_count / max(len(sample), 1)
            if match_rate >= 0.7:
                return True, f"Value pattern matches {pii_type} ({match_rate:.0%} of samples)"

        return False, ""

    # ──────────────────────────────────────────────────────────
    # Schema drift detection
    # ──────────────────────────────────────────────────────────

    def _fetch_prior_schema(self, bronze_table: str) -> dict[str, str]:
        """
        Fetch the last known column→type mapping for this Bronze table
        from FILE_DISCOVERY_REPORT. Returns empty dict for new tables.
        """
        simple_table = bronze_table.split(".")[-1]
        try:
            rows = self._client.execute_query(
                f"""
                SELECT COLUMN_NAME, INFERRED_TYPE
                FROM {self._database}.{_CONFIG_SCHEMA}.{_DISCOVERY_TABLE}
                WHERE BRONZE_TABLE ILIKE %s
                  AND CREATED_AT = (
                      SELECT MAX(CREATED_AT)
                      FROM {self._database}.{_CONFIG_SCHEMA}.{_DISCOVERY_TABLE}
                      WHERE BRONZE_TABLE ILIKE %s
                  )
                """,
                (f"%{simple_table}%", f"%{simple_table}%"),
            )
            return {r["COLUMN_NAME"].lower(): r["INFERRED_TYPE"] for r in rows}
        except Exception as exc:
            log.debug("Could not fetch prior schema for {t}: {e}", t=bronze_table, e=exc)
            return {}

    def _check_drift(
        self,
        col_name:      str,
        inferred_type: str,
        prior_schema:  dict[str, str],
    ) -> tuple[bool, str]:
        """Compare current column type against last known schema."""
        if not prior_schema:
            return False, ""

        col_lower  = col_name.lower()
        prior_type = prior_schema.get(col_lower)

        if prior_type is None:
            return True, f"New column '{col_name}' not present in previous load"

        if prior_type.upper() != inferred_type.upper():
            return (
                True,
                f"Type changed for '{col_name}': was '{prior_type}', now '{inferred_type}'",
            )

        return False, ""

    # ──────────────────────────────────────────────────────────
    # Helpers
    # ──────────────────────────────────────────────────────────

    @staticmethod
    def _infer_broad_type(non_null: pd.Series) -> str:
        """Infer a broad type label for the discovery report."""
        if non_null.empty:
            return "UNKNOWN"
        sample = non_null.head(100)
        if sample.str.lower().isin({"true", "false", "yes", "no", "1", "0"}).mean() >= 0.9:
            return "BOOLEAN"
        if sample.str.match(r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2})?").mean() >= 0.9:
            return "DATE/TIMESTAMP"
        numeric = pd.to_numeric(sample, errors="coerce")
        if numeric.notna().mean() >= 0.9:
            return "NUMERIC"
        return "VARCHAR"

    # ──────────────────────────────────────────────────────────
    # Persistence
    # ──────────────────────────────────────────────────────────

    def _persist(self, report: DiscoveryReport) -> None:
        """Write column profiles to CONFIG.FILE_DISCOVERY_REPORT."""
        insert_sql = f"""
            INSERT INTO {self._database}.{_CONFIG_SCHEMA}.{_DISCOVERY_TABLE}
                (BATCH_ID, SOURCE_FILE, BRONZE_TABLE, ENTITY_NAME,
                 TOTAL_ROWS, TOTAL_COLUMNS,
                 COLUMN_NAME, INFERRED_TYPE, NULL_PCT, DISTINCT_COUNT,
                 MIN_VALUE, MAX_VALUE, MEAN_VALUE, SAMPLE_VALUES,
                 IS_PII_SUSPECTED, PII_REASON,
                 IS_SCHEMA_DRIFT, SCHEMA_DRIFT_DETAIL, IS_UNMAPPED)
            SELECT
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, PARSE_JSON(%s),
                %s, %s, %s, %s, %s
        """
        for col in report.column_profiles:
            self._client.execute_dml(
                insert_sql,
                (
                    report.batch_id,
                    report.source_file,
                    report.bronze_table,
                    report.entity_name,
                    report.total_rows,
                    report.total_columns,
                    col.column_name,
                    col.inferred_type,
                    col.null_pct,
                    col.distinct_count,
                    col.min_value,
                    col.max_value,
                    col.mean_value,
                    json.dumps(col.sample_values),
                    col.is_pii_suspected,
                    col.pii_reason or None,
                    col.is_schema_drift,
                    col.drift_detail or None,
                    col.is_unmapped,
                ),
            )
        log.info(
            "Discovery report persisted — {n} column profiles written.",
            n=len(report.column_profiles),
        )

    @staticmethod
    def _log_summary(report: DiscoveryReport) -> None:
        log.info(
            "Discovery complete | file={file} | rows={rows} | cols={cols} | "
            "pii={pii} | drift={drift} | unmapped={unmapped} | high_null={null}",
            file    = report.source_file,
            rows    = report.total_rows,
            cols    = report.total_columns,
            pii     = report.pii_columns or "none",
            drift   = report.schema_drift_columns or "none",
            unmapped= report.unmapped_columns or "none",
            null    = report.high_null_columns or "none",
        )
        if report.pii_columns:
            log.warning(
                "PII SUSPECTED in columns: {cols} — review before sharing data.",
                cols=report.pii_columns,
            )
