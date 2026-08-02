"""
tests/test_file_parser.py

Unit tests for framework/ingestion/file_parser.py

Tests schema inference logic and quarantine rule suggestions
without any Snowflake or S3 connectivity.
"""

import pandas as pd
import pytest

from framework.ingestion.file_parser import (
    ColumnSchema,
    FileParser,
    ParsedSchema,
)


# ──────────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────────

@pytest.fixture
def parser() -> FileParser:
    return FileParser()


@pytest.fixture
def plan_df() -> pd.DataFrame:
    """Minimal Plan DataFrame (all strings, as from S3Reader)."""
    return pd.DataFrame({
        "plan_id":       ["P001", "P002", "P003"],
        "plan_name":     ["Alpha Fund", "Beta Fund", "Gamma Fund"],
        "plan_type":     ["401K", "403B", "IRA"],
        "effective_date":["2024-01-01", "2024-06-15", "2023-12-31"],
        "status":        ["ACTIVE", "ACTIVE", "INACTIVE"],
    })


@pytest.fixture
def mixed_types_df() -> pd.DataFrame:
    """DataFrame with various column types to exercise type inference."""
    return pd.DataFrame({
        "int_col":   ["1", "2", "3", "4", "5"],
        "float_col": ["1.1", "2.2", "3.3", "4.4", "5.5"],
        "date_col":  ["2024-01-01", "2024-02-01", "2024-03-01",
                      "2024-04-01", "2024-05-01"],
        "bool_col":  ["true", "false", "TRUE", "FALSE", "true"],
        "str_col":   ["hello", "world", "foo", "bar", "baz"],
        "ts_col":    [
            "2024-01-01T10:00:00",
            "2024-01-02T11:00:00",
            "2024-01-03T12:00:00",
            "2024-01-04T13:00:00",
            "2024-01-05T14:00:00",
        ],
    })


@pytest.fixture
def nullable_df() -> pd.DataFrame:
    """DataFrame with null-like values."""
    return pd.DataFrame({
        "id":    ["1", "2", "null", "4", ""],
        "value": ["a", "b", "c",   "d", "e"],
    })


# ──────────────────────────────────────────────────────────────
# infer_schema — basic
# ──────────────────────────────────────────────────────────────

class TestInferSchemaBasic:

    def test_returns_parsed_schema(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="RAW_PLAN")
        assert isinstance(schema, ParsedSchema)

    def test_table_name_is_upper(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="raw_plan")
        assert schema.table_name == "RAW_PLAN"

    def test_correct_column_count(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="RAW_PLAN")
        assert len(schema.columns) == len(plan_df.columns)

    def test_row_count_captured(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="RAW_PLAN")
        assert schema.row_count == len(plan_df)

    def test_source_file_stored(self, parser, plan_df):
        schema = parser.infer_schema(
            plan_df, table_name="RAW_PLAN", source_file="s3://bucket/plan.csv"
        )
        assert schema.source_file == "s3://bucket/plan.csv"

    def test_column_names_list(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="RAW_PLAN")
        assert "plan_id" in schema.column_names

    def test_get_column_by_name(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="RAW_PLAN")
        col = schema.get_column("plan_id")
        assert col is not None
        assert col.column_name == "plan_id"

    def test_get_column_case_insensitive(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="RAW_PLAN")
        assert schema.get_column("PLAN_ID") is not None


# ──────────────────────────────────────────────────────────────
# infer_schema — type inference
# ──────────────────────────────────────────────────────────────

class TestTypeInference:

    def test_integer_column(self, parser, mixed_types_df):
        schema = parser.infer_schema(mixed_types_df, table_name="T")
        col = schema.get_column("int_col")
        assert col.snowflake_type.startswith("NUMBER")

    def test_float_column(self, parser, mixed_types_df):
        schema = parser.infer_schema(mixed_types_df, table_name="T")
        col = schema.get_column("float_col")
        assert col.snowflake_type.startswith("NUMBER")

    def test_date_column(self, parser, mixed_types_df):
        schema = parser.infer_schema(mixed_types_df, table_name="T")
        col = schema.get_column("date_col")
        assert col.snowflake_type == "DATE"

    def test_boolean_column(self, parser, mixed_types_df):
        schema = parser.infer_schema(mixed_types_df, table_name="T")
        col = schema.get_column("bool_col")
        assert col.snowflake_type == "BOOLEAN"

    def test_string_column(self, parser, mixed_types_df):
        schema = parser.infer_schema(mixed_types_df, table_name="T")
        col = schema.get_column("str_col")
        assert col.snowflake_type.startswith("VARCHAR")

    def test_timestamp_column(self, parser, mixed_types_df):
        schema = parser.infer_schema(mixed_types_df, table_name="T")
        col = schema.get_column("ts_col")
        assert col.snowflake_type == "TIMESTAMP_NTZ"

    def test_all_null_column(self, parser):
        df = pd.DataFrame({"empty": ["null", "null", "null"]})
        schema = parser.infer_schema(df, table_name="T")
        col = schema.get_column("empty")
        assert col.null_pct == 1.0
        assert col.snowflake_type == "VARCHAR(500)"

    def test_varchar_sized_to_max_length(self, parser):
        df = pd.DataFrame({"short": ["ab", "cd", "ef"]})
        schema = parser.infer_schema(df, table_name="T")
        col = schema.get_column("short")
        # max length 2 → should round to VARCHAR(10) bucket
        assert "VARCHAR" in col.snowflake_type
        size = int(col.snowflake_type.replace("VARCHAR(", "").replace(")", ""))
        assert size >= 2


# ──────────────────────────────────────────────────────────────
# infer_schema — nullable detection
# ──────────────────────────────────────────────────────────────

class TestNullableDetection:

    def test_null_pct_calculated(self, parser, nullable_df):
        schema = parser.infer_schema(nullable_df, table_name="T")
        id_col = schema.get_column("id")
        # 2 out of 5 values are null-like ("null" and "")
        assert id_col.null_pct > 0.0

    def test_non_nullable_when_no_nulls(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="T")
        col = schema.get_column("plan_id")
        assert col.is_nullable is False

    def test_nullable_when_has_nulls(self, parser, nullable_df):
        schema = parser.infer_schema(nullable_df, table_name="T")
        col = schema.get_column("id")
        assert col.is_nullable is True


# ──────────────────────────────────────────────────────────────
# suggest_quarantine_rules
# ──────────────────────────────────────────────────────────────

class TestSuggestQuarantineRules:

    def test_returns_list(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="PLAN")
        assert isinstance(rules, list)

    def test_null_check_suggested_for_key_column(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="PLAN")
        rule_types = [r["rule_type"] for r in rules]
        assert "null_check" in rule_types

    def test_key_column_rule_is_error_severity(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="PLAN")
        key_rules = [r for r in rules if r["column_name"] == "plan_id"]
        assert any(r["severity"] == "ERROR" for r in key_rules)

    def test_ein_column_gets_regex_rule(self, parser):
        df = pd.DataFrame({"ein": ["12-3456789", "98-7654321"]})
        schema = parser.infer_schema(df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="PLAN_SPONSOR")
        regex_rules = [r for r in rules if r["rule_type"] == "regex"]
        assert any(r["column_name"] == "ein" for r in regex_rules)

    def test_cusip_column_gets_regex_rule(self, parser):
        df = pd.DataFrame({"cusip": ["037833100", "594918104"]})
        schema = parser.infer_schema(df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="ASSET")
        regex_rules = [r for r in rules if r["rule_type"] == "regex"]
        assert any(r["column_name"] == "cusip" for r in regex_rules)

    def test_entity_name_in_rules(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="PLAN")
        assert all(r["entity_name"] == "PLAN" for r in rules)

    def test_rule_ids_are_unique(self, parser, plan_df):
        schema = parser.infer_schema(plan_df, table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="PLAN")
        ids = [r["rule_id"] for r in rules]
        assert len(ids) == len(set(ids))

    def test_empty_dataframe_returns_no_rules(self, parser):
        schema = parser.infer_schema(pd.DataFrame(), table_name="T")
        rules  = parser.suggest_quarantine_rules(schema, entity_name="X")
        assert rules == []
