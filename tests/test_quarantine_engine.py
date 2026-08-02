"""
tests/test_quarantine_engine.py

Unit tests for framework/bronze/quarantine_engine.py

All five rule types are tested (null_check, regex, range,
referential, custom), plus QuarantineResult properties and
error-resilience behaviour.
No Snowflake or S3 connectivity required.
"""

import pandas as pd
import pytest

from framework.bronze.quarantine_engine import QuarantineEngine, QuarantineResult
from framework.common.mapping_engine import MappingEngine, QuarantineRule


# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────

def _make_rule(**kwargs) -> QuarantineRule:
    """Build a QuarantineRule with sensible defaults."""
    defaults = dict(
        rule_id=1,
        entity_name="TEST",
        column_name="col",
        rule_type="null_check",
        rule_expression="col IS NOT NULL",
        severity="ERROR",
        action="QUARANTINE",
        error_message="test rule",
        is_active=True,
    )
    defaults.update(kwargs)
    return QuarantineRule(**defaults)


def _make_engine(rules: list[QuarantineRule]) -> MappingEngine:
    """Build a MappingEngine stub that returns the given rules."""
    engine = MappingEngine(snowflake_client=None, use_db=False)
    # Bypass YAML loading by directly populating the cache
    for rule in rules:
        key = rule.entity_name.upper()
        engine._rules_cache.setdefault(key, []).append(rule)
    engine._loaded.add("rules")
    return engine


# ──────────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────────

@pytest.fixture
def plan_df() -> pd.DataFrame:
    return pd.DataFrame({
        "plan_id":   ["P001", "P002", "",    "P004", "P005"],
        "plan_name": ["Alpha","Beta", "Gamma","Delta",""],
        "amount":    ["100",  "200",  "300",  "400",  "500"],
        "status":    ["ACTIVE","INACTIVE","ACTIVE","PENDING","ACTIVE"],
    })


# ──────────────────────────────────────────────────────────────
# No-rules baseline
# ──────────────────────────────────────────────────────────────

class TestNoRules:

    def test_all_rows_pass_when_no_rules(self, plan_df):
        engine = _make_engine([])
        qe     = QuarantineEngine(engine)
        result = qe.apply(plan_df, entity_name="PLAN")

        assert len(result.clean_df) == len(plan_df)
        assert len(result.quarantine_df) == 0

    def test_quarantine_rate_is_zero(self, plan_df):
        engine = _make_engine([])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="PLAN")
        assert result.quarantine_rate == 0.0

    def test_total_input_property(self, plan_df):
        engine = _make_engine([])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="PLAN")
        assert result.total_input == len(plan_df)


# ──────────────────────────────────────────────────────────────
# null_check rule
# ──────────────────────────────────────────────────────────────

class TestNullCheckRule:

    def test_quarantines_empty_string(self, plan_df):
        rule   = _make_rule(column_name="plan_id", rule_type="null_check")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")

        # row index 2 has plan_id == ""
        assert len(result.quarantine_df) == 1

    def test_clean_rows_exclude_quarantined(self, plan_df):
        rule   = _make_rule(column_name="plan_id", rule_type="null_check")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")

        assert len(result.clean_df) == len(plan_df) - len(result.quarantine_df)

    def test_quarantine_reason_populated(self, plan_df):
        rule   = _make_rule(column_name="plan_id", rule_type="null_check",
                            error_message="plan_id must not be empty")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")

        assert "_quarantine_reason" in result.quarantine_df.columns
        assert "plan_id must not be empty" in result.quarantine_df["_quarantine_reason"].iloc[0]

    def test_wildcard_column_catches_all_null_row(self):
        df = pd.DataFrame({
            "a": ["null", "1"],
            "b": ["none", "2"],
        })
        rule   = _make_rule(column_name="*", rule_type="null_check")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1

    def test_column_not_in_df_skips_gracefully(self, plan_df):
        rule   = _make_rule(column_name="nonexistent", rule_type="null_check")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")
        # No rows should be quarantined for a missing column
        assert len(result.quarantine_df) == 0


# ──────────────────────────────────────────────────────────────
# regex rule
# ──────────────────────────────────────────────────────────────

class TestRegexRule:

    def test_quarantines_non_matching_value(self):
        df = pd.DataFrame({"ein": ["12-3456789", "bad-ein", "98-7654321"]})
        rule   = _make_rule(
            column_name="ein",
            rule_type="regex",
            rule_expression=r"^\d{2}-\d{7}$",
            severity="ERROR",
            action="QUARANTINE",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1

    def test_warning_severity_does_not_quarantine(self):
        df = pd.DataFrame({"ein": ["bad-ein"]})
        rule   = _make_rule(
            column_name="ein",
            rule_type="regex",
            rule_expression=r"^\d{2}-\d{7}$",
            severity="WARNING",
            action="WARN",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        # WARNING rule — row should still be in clean_df
        assert len(result.clean_df) == 1
        assert len(result.quarantine_df) == 0

    def test_null_values_skip_regex_check(self):
        df = pd.DataFrame({"ein": ["null", "none", ""]})
        rule   = _make_rule(
            column_name="ein",
            rule_type="regex",
            rule_expression=r"^\d{2}-\d{7}$",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        # Null values should not fail regex — use null_check for that
        assert len(result.quarantine_df) == 0

    def test_invalid_regex_skips_gracefully(self, plan_df):
        rule   = _make_rule(
            column_name="plan_id",
            rule_type="regex",
            rule_expression="[invalid regex(",
        )
        engine = _make_engine([rule])
        # Should not raise; just skip the rule
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")
        assert len(result.clean_df) == len(plan_df)


# ──────────────────────────────────────────────────────────────
# range rule
# ──────────────────────────────────────────────────────────────

class TestRangeRule:

    def test_quarantines_below_min(self):
        df = pd.DataFrame({"amount": ["-1", "50", "100"]})
        rule   = _make_rule(column_name="amount", rule_type="range",
                            rule_expression="0:200")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1

    def test_quarantines_above_max(self):
        df = pd.DataFrame({"amount": ["50", "100", "999"]})
        rule   = _make_rule(column_name="amount", rule_type="range",
                            rule_expression="0:200")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1

    def test_no_quarantine_within_range(self):
        df = pd.DataFrame({"amount": ["0", "100", "200"]})
        rule   = _make_rule(column_name="amount", rule_type="range",
                            rule_expression="0:200")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 0

    def test_min_only_range(self):
        df = pd.DataFrame({"amount": ["-5", "0", "100"]})
        rule   = _make_rule(column_name="amount", rule_type="range",
                            rule_expression="0:")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1

    def test_max_only_range(self):
        df = pd.DataFrame({"amount": ["100", "999"]})
        rule   = _make_rule(column_name="amount", rule_type="range",
                            rule_expression=":500")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1


# ──────────────────────────────────────────────────────────────
# referential rule
# ──────────────────────────────────────────────────────────────

class TestReferentialRule:

    def test_quarantines_value_not_in_allowed_set(self, plan_df):
        rule   = _make_rule(
            column_name="status",
            rule_type="referential",
            rule_expression="ACTIVE,INACTIVE",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")
        # "PENDING" is not in allowed set
        assert len(result.quarantine_df) == 1

    def test_passes_all_values_in_allowed_set(self):
        df = pd.DataFrame({"status": ["ACTIVE", "INACTIVE", "ACTIVE"]})
        rule   = _make_rule(
            column_name="status",
            rule_type="referential",
            rule_expression="ACTIVE,INACTIVE",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 0

    def test_case_insensitive_comparison(self):
        df = pd.DataFrame({"status": ["active", "ACTIVE"]})
        rule   = _make_rule(
            column_name="status",
            rule_type="referential",
            rule_expression="ACTIVE",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 0


# ──────────────────────────────────────────────────────────────
# custom rule
# ──────────────────────────────────────────────────────────────

class TestCustomRule:

    def test_custom_rule_fails_rows(self):
        df = pd.DataFrame({"amount": ["100", "0", "50"]})
        rule   = _make_rule(
            column_name="amount",
            rule_type="custom",
            rule_expression="amount != '0'",
        )
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(df, entity_name="TEST")
        assert len(result.quarantine_df) == 1

    def test_bad_custom_expression_skips_gracefully(self, plan_df):
        rule   = _make_rule(
            column_name="*",
            rule_type="custom",
            rule_expression="this is not valid python eval @@@@",
        )
        engine = _make_engine([rule])
        # Should not raise
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")
        assert len(result.clean_df) == len(plan_df)


# ──────────────────────────────────────────────────────────────
# REJECT action
# ──────────────────────────────────────────────────────────────

class TestRejectAction:

    def test_reject_raises_on_violation(self):
        df = pd.DataFrame({"plan_id": [""]})
        rule   = _make_rule(
            column_name="plan_id",
            rule_type="null_check",
            severity="ERROR",
            action="REJECT",
        )
        engine = _make_engine([rule])
        with pytest.raises(RuntimeError, match="REJECT rule"):
            QuarantineEngine(engine).apply(df, entity_name="TEST")


# ──────────────────────────────────────────────────────────────
# QuarantineResult properties
# ──────────────────────────────────────────────────────────────

class TestQuarantineResult:

    def test_summary_contains_expected_keys(self, plan_df):
        engine = _make_engine([])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="PLAN")
        for key in ("total", "clean", "quarantined", "quarantine_rate"):
            assert key in result.summary

    def test_summary_counts_correct(self, plan_df):
        rule   = _make_rule(column_name="plan_id", rule_type="null_check")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")

        assert result.summary["total"]       == len(plan_df)
        assert result.summary["clean"]       == len(result.clean_df)
        assert result.summary["quarantined"] == len(result.quarantine_df)

    def test_quarantine_rate_calculation(self, plan_df):
        rule   = _make_rule(column_name="plan_id", rule_type="null_check")
        engine = _make_engine([rule])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")

        expected = len(result.quarantine_df) / len(plan_df)
        assert abs(result.quarantine_rate - expected) < 1e-6

    def test_multiple_error_rules_union_quarantine(self, plan_df):
        """A row failing ANY ERROR rule is quarantined."""
        rule1 = _make_rule(rule_id=1, column_name="plan_id",  rule_type="null_check")
        rule2 = _make_rule(rule_id=2, column_name="plan_name", rule_type="null_check")
        engine = _make_engine([rule1, rule2])
        result = QuarantineEngine(engine).apply(plan_df, entity_name="TEST")

        # row 2: plan_id == "" ; row 4: plan_name == ""
        assert len(result.quarantine_df) == 2
