"""
framework/bronze/quarantine_engine.py

Applies configurable data quality rules to a raw DataFrame and
splits records into two sets:
  - clean_df:      records that passed all ERROR-severity rules
  - quarantine_df: records that failed at least one ERROR rule

WARNING-severity failures are logged and flagged but the record
still flows through to clean_df.

Rules are loaded from MappingEngine (Snowflake CONFIG table or
YAML fallback). New rules can be added to config/quarantine_rules.yaml
or CONFIG.QUARANTINE_RULES without touching this code.

Rule types supported:
  null_check   — column must not be null / empty string
  regex        — column value must match a regular expression
  range        — numeric value must fall within [min, max]
  referential  — value must be in an allowed set
  custom       — arbitrary pandas-eval expression on the row

Usage:
    from framework.bronze.quarantine_engine import QuarantineEngine

    engine = QuarantineEngine(mapping_engine=mapping_engine)
    result = engine.apply(df=df, entity_name="PLAN", source_file="s3://…")

    result.clean_df        # DataFrame — safe records
    result.quarantine_df   # DataFrame — failed records
    result.summary         # dict with counts and rule breakdown
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine, QuarantineRule

log = get_logger(__name__)


# ──────────────────────────────────────────────────────────────
# Result container
# ──────────────────────────────────────────────────────────────

@dataclass
class QuarantineResult:
    """Outcome of a quarantine engine run."""
    clean_df:      pd.DataFrame
    quarantine_df: pd.DataFrame          # includes _quarantine_reason column
    summary:       dict[str, Any] = field(default_factory=dict)

    @property
    def total_input(self) -> int:
        return len(self.clean_df) + len(self.quarantine_df)

    @property
    def quarantine_rate(self) -> float:
        if self.total_input == 0:
            return 0.0
        return round(len(self.quarantine_df) / self.total_input, 4)


# ──────────────────────────────────────────────────────────────
# QuarantineEngine
# ──────────────────────────────────────────────────────────────

class QuarantineEngine:
    """
    Evaluates quarantine rules against a DataFrame and partitions
    rows into clean and quarantined sets.

    Args:
        mapping_engine: MappingEngine instance that provides rules.
    """

    def __init__(self, mapping_engine: MappingEngine) -> None:
        self._engine = mapping_engine

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def apply(
        self,
        df: pd.DataFrame,
        entity_name: str,
        source_file: str = "",
        batch_id: str = "",
    ) -> QuarantineResult:
        """
        Apply all active quarantine rules for the given entity.

        Args:
            df:          Raw DataFrame (all-string from S3Reader).
            entity_name: Business entity name (PLAN, ASSET, etc.).
            source_file: S3 URI for logging context.
            batch_id:    Pipeline run ID for traceability.

        Returns:
            QuarantineResult with clean_df, quarantine_df, and summary.
        """
        rules = self._engine.get_quarantine_rules(entity_name)
        if not rules:
            log.info(
                "No quarantine rules found for entity={entity} — all rows pass.",
                entity=entity_name,
            )
            return QuarantineResult(
                clean_df      = df.copy(),
                quarantine_df = pd.DataFrame(columns=list(df.columns) + ["_quarantine_reason"]),
                summary       = {
                    "total":           len(df),
                    "clean":           len(df),
                    "quarantined":     0,
                    "quarantine_rate": 0.0,
                    "rules_applied":   0,
                },
            )

        log.info(
            "Applying {n} quarantine rule(s) to {rows} rows  entity={entity}",
            n=len(rules),
            rows=len(df),
            entity=entity_name,
        )

        # Working copy — we'll track per-row failure state here
        work = df.copy().reset_index(drop=True)
        # Mask: True = row has been quarantined by at least one ERROR rule
        quarantine_mask    = pd.Series(False, index=work.index)
        quarantine_reasons = pd.Series("", index=work.index)

        rule_stats: dict[int, dict] = {}

        for rule in rules:
            fail_mask, warn_mask = self._evaluate_rule(work, rule)

            # Accumulate quarantine mask for ERROR rules
            if rule.action == "QUARANTINE" and rule.severity == "ERROR":
                newly_failed = fail_mask & ~quarantine_mask
                count        = int(newly_failed.sum())
                if count:
                    log.warning(
                        "Rule {rid} [{rtype}] quarantined {n} row(s)  col={col}",
                        rid=rule.rule_id,
                        rtype=rule.rule_type,
                        n=count,
                        col=rule.column_name,
                    )
                    quarantine_mask |= fail_mask
                    # Record first failure reason per row
                    first_fail = newly_failed
                    quarantine_reasons[first_fail] = (
                        f"Rule {rule.rule_id}: {rule.error_message}"
                    )

            elif rule.severity == "WARNING" and warn_mask.any():
                count = int(warn_mask.sum())
                log.warning(
                    "Rule {rid} [{rtype}] WARNING on {n} row(s)  col={col}  msg={msg}",
                    rid=rule.rule_id,
                    rtype=rule.rule_type,
                    n=count,
                    col=rule.column_name,
                    msg=rule.error_message,
                )

            elif rule.action == "REJECT":
                if fail_mask.any():
                    raise RuntimeError(
                        f"REJECT rule {rule.rule_id} triggered on "
                        f"{int(fail_mask.sum())} row(s): {rule.error_message}"
                    )

            rule_stats[rule.rule_id] = {
                "rule_type":     rule.rule_type,
                "column":        rule.column_name,
                "failed_count":  int(fail_mask.sum()),
                "severity":      rule.severity,
                "action":        rule.action,
            }

        # Split DataFrames
        clean_df      = work[~quarantine_mask].copy()
        quarantine_df = work[quarantine_mask].copy()
        quarantine_df["_quarantine_reason"] = quarantine_reasons[quarantine_mask].values

        summary = {
            "entity":          entity_name,
            "source_file":     source_file,
            "batch_id":        batch_id,
            "total":           len(work),
            "clean":           len(clean_df),
            "quarantined":     len(quarantine_df),
            "quarantine_rate": round(len(quarantine_df) / max(len(work), 1), 4),
            "rules_applied":   len(rules),
            "rule_stats":      rule_stats,
            "evaluated_at":    datetime.now(timezone.utc).isoformat(),
        }

        log.info(
            "Quarantine complete — total={total}  clean={clean}  "
            "quarantined={quarantined}  rate={quarantine_rate:.1%}",
            **summary,
        )

        return QuarantineResult(
            clean_df      = clean_df,
            quarantine_df = quarantine_df,
            summary       = summary,
        )

    # ──────────────────────────────────────────────────────────
    # Rule evaluators
    # ──────────────────────────────────────────────────────────

    def _evaluate_rule(
        self,
        df: pd.DataFrame,
        rule: QuarantineRule,
    ) -> tuple[pd.Series, pd.Series]:
        """
        Evaluate a single rule against the DataFrame.

        Returns:
            (fail_mask, warn_mask) — boolean Series aligned to df.index.
            fail_mask is True where the row violates the rule.
            warn_mask == fail_mask for WARNING rules; all-False for ERROR.
        """
        try:
            if rule.rule_type == "null_check":
                fail_mask = self._eval_null_check(df, rule)
            elif rule.rule_type == "regex":
                fail_mask = self._eval_regex(df, rule)
            elif rule.rule_type == "range":
                fail_mask = self._eval_range(df, rule)
            elif rule.rule_type == "referential":
                fail_mask = self._eval_referential(df, rule)
            elif rule.rule_type == "custom":
                fail_mask = self._eval_custom(df, rule)
            else:
                log.warning(
                    "Unknown rule_type '{rt}' for rule {rid} — skipping.",
                    rt=rule.rule_type,
                    rid=rule.rule_id,
                )
                fail_mask = pd.Series(False, index=df.index)
        except Exception as exc:
            # Rule evaluation errors should not crash the pipeline
            log.error(
                "Error evaluating rule {rid} [{rtype}]: {exc}",
                rid=rule.rule_id,
                rtype=rule.rule_type,
                exc=exc,
            )
            fail_mask = pd.Series(False, index=df.index)

        warn_mask = fail_mask if rule.severity == "WARNING" else pd.Series(False, index=df.index)
        return fail_mask, warn_mask

    # ── Individual rule type implementations ──────────────────

    @staticmethod
    def _eval_null_check(df: pd.DataFrame, rule: QuarantineRule) -> pd.Series:
        """
        Fail rows where the target column is null or empty.
        Wildcard column_name ('*') checks all columns for all-null rows.
        """
        if rule.column_name == "*":
            # Row-level: all columns are null/empty
            return df.apply(
                lambda row: all(
                    str(v).strip().lower() in {"", "null", "none", "nan"}
                    for v in row
                ),
                axis=1,
            )

        col = rule.column_name
        if col not in df.columns:
            log.debug("Null-check column '{col}' not in DataFrame — skipping.", col=col)
            return pd.Series(False, index=df.index)

        series = df[col].astype(str).str.strip()
        return series.str.lower().isin({"", "null", "none", "nan", "na", "n/a"})

    @staticmethod
    def _eval_regex(df: pd.DataFrame, rule: QuarantineRule) -> pd.Series:
        """
        Fail rows where the column value does NOT match the regex.
        Null/empty values are excluded from the regex check
        (use a null_check rule to catch those separately).
        """
        col = rule.column_name
        if col not in df.columns:
            log.debug("Regex column '{col}' not in DataFrame — skipping.", col=col)
            return pd.Series(False, index=df.index)

        try:
            pattern = re.compile(rule.rule_expression)
        except re.error as exc:
            log.error(
                "Invalid regex in rule {rid}: {expr}  error={exc}",
                rid=rule.rule_id,
                expr=rule.rule_expression,
                exc=exc,
            )
            return pd.Series(False, index=df.index)

        series    = df[col].astype(str).str.strip()
        is_null   = series.str.lower().isin({"", "null", "none", "nan"})
        no_match  = ~series.str.match(pattern, na=False)

        # Only fail non-null rows that don't match
        return no_match & ~is_null

    @staticmethod
    def _eval_range(df: pd.DataFrame, rule: QuarantineRule) -> pd.Series:
        """
        Fail rows where a numeric column value falls outside [min, max].
        rule_expression format: "min:max"  e.g. "0:100"
        Either bound can be omitted: ":100" or "0:"
        """
        col = rule.column_name
        if col not in df.columns:
            return pd.Series(False, index=df.index)

        parts   = rule.rule_expression.split(":")
        min_val = float(parts[0]) if parts[0].strip() else None
        max_val = float(parts[1]) if len(parts) > 1 and parts[1].strip() else None

        numeric = pd.to_numeric(df[col], errors="coerce")
        fail    = pd.Series(False, index=df.index)

        if min_val is not None:
            fail |= numeric < min_val
        if max_val is not None:
            fail |= numeric > max_val

        # Rows that couldn't be parsed to numeric also fail
        fail |= numeric.isna() & df[col].astype(str).str.strip().ne("")
        return fail

    @staticmethod
    def _eval_referential(df: pd.DataFrame, rule: QuarantineRule) -> pd.Series:
        """
        Fail rows where the column value is not in the allowed set.
        rule_expression: comma-separated allowed values
        e.g. "ACTIVE,INACTIVE,PENDING"
        """
        col = rule.column_name
        if col not in df.columns:
            return pd.Series(False, index=df.index)

        allowed = {
            v.strip().upper()
            for v in rule.rule_expression.split(",")
        }
        series  = df[col].astype(str).str.strip().str.upper()
        is_null = series.str.lower().isin({"", "null", "none", "nan"})

        return ~series.isin(allowed) & ~is_null

    @staticmethod
    def _eval_custom(df: pd.DataFrame, rule: QuarantineRule) -> pd.Series:
        """
        Evaluate a custom Python expression using pandas DataFrame.eval().
        The expression must return a boolean Series.
        Example: "plan_id.str.len() > 0 and status != 'DELETED'"
        """
        try:
            result = df.eval(rule.rule_expression)
            if isinstance(result, pd.Series) and result.dtype == bool:
                # Custom rule expression returns True when the row is VALID
                # Fail mask is where it returns False
                return ~result
            # If expression doesn't return a bool series, skip safely
            log.warning(
                "Custom rule {rid} expression did not return a bool Series — skipping.",
                rid=rule.rule_id,
            )
            return pd.Series(False, index=df.index)
        except Exception as exc:
            log.error(
                "Custom rule {rid} evaluation error: {exc}", rid=rule.rule_id, exc=exc
            )
            return pd.Series(False, index=df.index)
