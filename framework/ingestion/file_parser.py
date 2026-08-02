"""
framework/ingestion/file_parser.py

Schema inference and file metadata extraction.

Given a raw pandas DataFrame (all-string, as read from Bronze),
this module:
  1. Infers the best-fit Snowflake data type for each column
  2. Produces a ParsedSchema — a list of ColumnSchema objects
     used by table_manager.py to auto-create Bronze tables
  3. Suggests quarantine rules for any columns that look like
     they carry important business keys or constrained values

Usage:
    from framework.ingestion.file_parser import FileParser

    parser  = FileParser()
    schema  = parser.infer_schema(df, table_name="RAW_PLAN")
    rules   = parser.suggest_quarantine_rules(schema)
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Optional

import pandas as pd

from framework.common.logger import get_logger

log = get_logger(__name__)

# ──────────────────────────────────────────────────────────────
# Heuristic thresholds
# ──────────────────────────────────────────────────────────────
_NULL_TOKENS    = {"", "null", "none", "na", "n/a", "nan", "#n/a", "nil"}
_DATE_PATTERNS  = [
    re.compile(r"^\d{4}-\d{2}-\d{2}$"),                       # YYYY-MM-DD
    re.compile(r"^\d{2}/\d{2}/\d{4}$"),                       # MM/DD/YYYY
    re.compile(r"^\d{2}-\d{2}-\d{4}$"),                       # DD-MM-YYYY
]
_TIMESTAMP_PATTERNS = [
    re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}"),  # ISO 8601
    re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}"),            # US datetime
]
_INTEGER_RE     = re.compile(r"^-?\d+$")
_FLOAT_RE       = re.compile(r"^-?\d+\.\d+$")
_BOOLEAN_TOKENS = {"true", "false", "yes", "no", "1", "0", "y", "n"}

# Fraction of non-null values that must match a type to claim it
_TYPE_MATCH_THRESHOLD = 0.90

# Keywords that hint a column is a primary / business key
_KEY_KEYWORDS = {"_id", "_key", "_code", "_num", "_ref", "id", "key", "code"}

# Keywords that hint at email, phone, date, amount for rule suggestion
_RULE_HINTS: dict[str, str] = {
    "email":   r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$",
    "phone":   r"^\+?[\d\s\-().]{7,20}$",
    "zip":     r"^\d{5}(-\d{4})?$",
    "postal":  r"^\d{5}(-\d{4})?$",
    "ein":     r"^\d{2}-\d{7}$",
    "cusip":   r"^[A-Z0-9]{9}$",
    "isin":    r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$",
    "ticker":  r"^[A-Z]{1,5}$",
}


# ──────────────────────────────────────────────────────────────
# Data classes
# ──────────────────────────────────────────────────────────────

@dataclass
class ColumnSchema:
    """Inferred schema for a single DataFrame column."""
    column_name:      str
    snowflake_type:   str          # e.g. VARCHAR(500), NUMBER(18,4), DATE
    is_nullable:      bool
    null_pct:         float        # 0.0 – 1.0
    sample_values:    list[str]    = field(default_factory=list)
    inferred_from:    str          = "heuristic"
    suggested_rule:   Optional[str] = None   # regex hint if applicable


@dataclass
class ParsedSchema:
    """Full schema inferred from a DataFrame."""
    table_name:   str
    columns:      list[ColumnSchema]
    row_count:    int
    source_file:  str = ""

    @property
    def column_names(self) -> list[str]:
        return [c.column_name for c in self.columns]

    def get_column(self, name: str) -> ColumnSchema | None:
        name_upper = name.upper()
        return next((c for c in self.columns if c.column_name.upper() == name_upper), None)


# ──────────────────────────────────────────────────────────────
# FileParser
# ──────────────────────────────────────────────────────────────

class FileParser:
    """
    Infers Snowflake-compatible schemas from all-string DataFrames
    and suggests quarantine rules for important columns.
    """

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def infer_schema(
        self,
        df: pd.DataFrame,
        table_name: str,
        source_file: str = "",
    ) -> ParsedSchema:
        """
        Infer a Snowflake-compatible schema from a string DataFrame.

        Args:
            df:          All-string DataFrame from S3Reader.
            table_name:  Target Bronze table name (used in ParsedSchema).
            source_file: S3 path of the originating file (for metadata).

        Returns:
            A ParsedSchema with one ColumnSchema per column.
        """
        log.info(
            "Inferring schema for table={table}  rows={rows}  cols={cols}",
            table=table_name,
            rows=len(df),
            cols=len(df.columns),
        )

        # Normalise column names: strip whitespace, upper-case
        df.columns = [str(c).strip() for c in df.columns]

        columns: list[ColumnSchema] = []
        for col in df.columns:
            col_schema = self._infer_column(df[col], col)
            columns.append(col_schema)

        schema = ParsedSchema(
            table_name  = table_name.upper(),
            columns     = columns,
            row_count   = len(df),
            source_file = source_file,
        )
        log.info(
            "Schema inferred: {n} columns for {table}",
            n=len(columns),
            table=table_name,
        )
        return schema

    def suggest_quarantine_rules(
        self,
        schema: ParsedSchema,
        entity_name: str = "UNKNOWN",
    ) -> list[dict]:
        """
        Suggest quarantine rules based on inferred schema.

        Rules are suggested for:
          - NOT NULL constraints (low null %, key-like column names)
          - Regex patterns (email, EIN, CUSIP, ISIN, date, etc.)

        Args:
            schema:      ParsedSchema from infer_schema().
            entity_name: Entity the rules will be attached to.

        Returns:
            List of rule dicts compatible with quarantine_rules.yaml format.
        """
        rules: list[dict] = []
        rule_id = 900  # start above seeded rule IDs to avoid collision

        for col in schema.columns:
            col_lower = col.column_name.lower()

            # Suggest NOT NULL rule for key-like columns or very low null %
            is_key_col = any(kw in col_lower for kw in _KEY_KEYWORDS)
            if is_key_col or col.null_pct < 0.01:
                rules.append({
                    "rule_id":        rule_id,
                    "entity_name":    entity_name,
                    "column_name":    col.column_name,
                    "rule_type":      "null_check",
                    "rule_expression": (
                        f"{col.column_name} IS NOT NULL "
                        f"AND TRIM({col.column_name}) != ''"
                    ),
                    "severity":       "ERROR" if is_key_col else "WARNING",
                    "action":         "QUARANTINE" if is_key_col else "WARN",
                    "error_message":  f"{col.column_name} must not be null or empty",
                    "is_active":      True,
                })
                rule_id += 1

            # Suggest regex rule from column name hints
            for hint_keyword, pattern in _RULE_HINTS.items():
                if hint_keyword in col_lower:
                    rules.append({
                        "rule_id":        rule_id,
                        "entity_name":    entity_name,
                        "column_name":    col.column_name,
                        "rule_type":      "regex",
                        "rule_expression": pattern,
                        "severity":       "WARNING",
                        "action":         "WARN",
                        "error_message":  (
                            f"{col.column_name} does not match expected "
                            f"{hint_keyword.upper()} format"
                        ),
                        "is_active":      True,
                    })
                    rule_id += 1
                    break  # one regex rule per column

            # Propagate already-inferred suggested rule from column schema
            if col.suggested_rule and not any(
                r["column_name"] == col.column_name and r["rule_type"] == "regex"
                for r in rules
            ):
                rules.append({
                    "rule_id":        rule_id,
                    "entity_name":    entity_name,
                    "column_name":    col.column_name,
                    "rule_type":      "regex",
                    "rule_expression": col.suggested_rule,
                    "severity":       "WARNING",
                    "action":         "WARN",
                    "error_message":  (
                        f"{col.column_name} does not match inferred format pattern"
                    ),
                    "is_active":      True,
                })
                rule_id += 1

        log.info(
            "Suggested {n} quarantine rules for entity={entity}",
            n=len(rules),
            entity=entity_name,
        )
        return rules

    # ──────────────────────────────────────────────────────────
    # Internal: column type inference
    # ──────────────────────────────────────────────────────────

    def _infer_column(self, series: pd.Series, col_name: str) -> ColumnSchema:
        """Infer the Snowflake type for a single string Series."""
        # Normalise: strip whitespace
        clean = series.astype(str).str.strip()

        # Identify null-like values
        null_mask   = clean.str.lower().isin(_NULL_TOKENS)
        null_pct    = null_mask.mean()
        non_null    = clean[~null_mask]
        is_nullable = null_pct > 0.0

        if non_null.empty:
            return ColumnSchema(
                column_name    = col_name,
                snowflake_type = "VARCHAR(500)",
                is_nullable    = True,
                null_pct       = 1.0,
                sample_values  = [],
                inferred_from  = "all_null",
            )

        samples = non_null.head(5).tolist()

        # Try types from most to least restrictive
        sf_type, rule = self._classify_type(non_null)

        return ColumnSchema(
            column_name    = col_name,
            snowflake_type = sf_type,
            is_nullable    = bool(is_nullable),
            null_pct       = round(float(null_pct), 4),
            sample_values  = samples,
            inferred_from  = "heuristic",
            suggested_rule = rule,
        )

    def _classify_type(
        self, non_null: pd.Series
    ) -> tuple[str, str | None]:
        """
        Classify the Snowflake type for a non-null string series.

        Returns:
            Tuple of (snowflake_type_str, optional_regex_rule).
        """
        total = len(non_null)

        # ── BOOLEAN ──────────────────────────────────────────
        bool_match = non_null.str.lower().isin(_BOOLEAN_TOKENS).sum()
        if bool_match / total >= _TYPE_MATCH_THRESHOLD:
            return "BOOLEAN", None

        # ── TIMESTAMP ────────────────────────────────────────
        for pat in _TIMESTAMP_PATTERNS:
            ts_match = non_null.str.match(pat).sum()
            if ts_match / total >= _TYPE_MATCH_THRESHOLD:
                return "TIMESTAMP_NTZ", None

        # ── DATE ─────────────────────────────────────────────
        for pat in _DATE_PATTERNS:
            dt_match = non_null.str.match(pat).sum()
            if dt_match / total >= _TYPE_MATCH_THRESHOLD:
                return "DATE", None

        # ── INTEGER ──────────────────────────────────────────
        int_match = non_null.str.match(_INTEGER_RE).sum()
        if int_match / total >= _TYPE_MATCH_THRESHOLD:
            max_len = non_null.str.len().max()
            precision = max(18, int(max_len) + 2)
            return f"NUMBER({precision},0)", None

        # ── FLOAT ────────────────────────────────────────────
        float_match = non_null.str.match(_FLOAT_RE).sum()
        if float_match / total >= _TYPE_MATCH_THRESHOLD:
            return "NUMBER(28,8)", None

        # ── VARCHAR — sized to observed max length ────────────
        max_len   = int(non_null.str.len().max())
        # Round up to the nearest sensible bucket
        varchar_size = self._round_varchar(max_len)

        # Detect if the column looks uniform enough for a regex rule
        rule = self._detect_pattern(non_null)

        return f"VARCHAR({varchar_size})", rule

    @staticmethod
    def _round_varchar(max_len: int) -> int:
        """Round max observed length to a tidy VARCHAR bucket."""
        for bucket in (10, 20, 36, 50, 100, 200, 500, 1000, 2000, 4000, 16777216):
            if max_len <= bucket:
                return bucket
        return 16777216  # Snowflake max VARCHAR

    @staticmethod
    def _detect_pattern(series: pd.Series) -> str | None:
        """
        Heuristically detect if the column values follow a consistent
        format (e.g. UUID, ISO date, numeric code) and return a regex.
        """
        # UUID
        uuid_re = re.compile(
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            re.IGNORECASE,
        )
        if series.str.match(uuid_re).mean() >= _TYPE_MATCH_THRESHOLD:
            return (
                r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
                r"-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
            )

        # Looks like a fixed-length code (all same length, alphanumeric)
        lengths = series.str.len()
        if lengths.nunique() == 1:
            fixed_len = int(lengths.iloc[0])
            if 2 <= fixed_len <= 20:
                return f"^[A-Za-z0-9]{{{{  {fixed_len}  }}}}$"

        return None
