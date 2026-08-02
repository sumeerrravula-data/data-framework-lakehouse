"""
tests/test_bronze_table_manager.py

Unit tests for framework/bronze/table_manager.py

Tests DDL generation, table naming, and schema evolution logic
using a mocked SnowflakeClient — no live Snowflake connection needed.
"""

from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest

from framework.bronze.table_manager import (
    BronzeTableManager,
    _FRAMEWORK_COLUMN_NAMES,
)
from framework.ingestion.file_parser import ColumnSchema, FileParser, ParsedSchema


# ──────────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────────

@pytest.fixture
def mock_client() -> MagicMock:
    client = MagicMock()
    client.table_exists.return_value = False
    client.get_table_columns.return_value = []
    return client


@pytest.fixture
def mgr(mock_client) -> BronzeTableManager:
    return BronzeTableManager(
        snowflake_client=mock_client,
        database="LAKEHOUSE_DB",
        schema="BRONZE",
    )


@pytest.fixture
def simple_schema() -> ParsedSchema:
    """Minimal ParsedSchema with two columns."""
    return ParsedSchema(
        table_name  = "RAW_PLAN",
        columns     = [
            ColumnSchema("plan_id",   "VARCHAR(50)",  is_nullable=False, null_pct=0.0),
            ColumnSchema("plan_name", "VARCHAR(255)", is_nullable=True,  null_pct=0.1),
        ],
        row_count   = 100,
        source_file = "s3://bucket/plan.csv",
    )


# ──────────────────────────────────────────────────────────────
# derive_table_name
# ──────────────────────────────────────────────────────────────

class TestDeriveTableName:

    def test_entity_name_takes_priority(self, mgr):
        assert mgr.derive_table_name("plan_data.csv", "PLAN") == "RAW_PLAN"

    def test_file_stem_used_when_no_entity(self, mgr):
        assert mgr.derive_table_name("plan_data.csv", None) == "RAW_PLAN_DATA"

    def test_special_chars_sanitised(self, mgr):
        name = mgr.derive_table_name("my-file (1).csv", None)
        assert " " not in name
        assert "-" not in name
        assert "(" not in name

    def test_always_upper(self, mgr):
        assert mgr.derive_table_name("myfile.csv", "plan") == "RAW_PLAN"

    def test_no_double_underscores(self, mgr):
        name = mgr.derive_table_name("my__file.csv", None)
        assert "__" not in name

    def test_entity_name_with_spaces_cleaned(self, mgr):
        name = mgr.derive_table_name("f.csv", "PLAN SPONSOR")
        assert " " not in name


# ──────────────────────────────────────────────────────────────
# ensure_table — new table
# ──────────────────────────────────────────────────────────────

class TestEnsureTableNew:

    def test_calls_execute_ddl_on_create(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = False
        mgr.ensure_table(simple_schema, entity_name="PLAN")
        mock_client.execute_ddl.assert_called_once()

    def test_create_ddl_contains_table_name(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = False
        mgr.ensure_table(simple_schema, entity_name="PLAN")
        ddl = mock_client.execute_ddl.call_args[0][0]
        assert "RAW_PLAN" in ddl

    def test_create_ddl_contains_user_columns(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = False
        mgr.ensure_table(simple_schema, entity_name="PLAN")
        ddl = mock_client.execute_ddl.call_args[0][0]
        assert "PLAN_ID" in ddl
        assert "PLAN_NAME" in ddl

    def test_create_ddl_contains_all_framework_columns(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = False
        mgr.ensure_table(simple_schema, entity_name="PLAN")
        ddl = mock_client.execute_ddl.call_args[0][0].upper()
        for col in _FRAMEWORK_COLUMN_NAMES:
            assert col.upper() in ddl

    def test_dry_run_does_not_call_execute_ddl(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = False
        mgr.ensure_table(simple_schema, entity_name="PLAN", dry_run=True)
        mock_client.execute_ddl.assert_not_called()

    def test_returns_fully_qualified_name(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = False
        fq = mgr.ensure_table(simple_schema, entity_name="PLAN")
        assert fq == "LAKEHOUSE_DB.BRONZE.RAW_PLAN"


# ──────────────────────────────────────────────────────────────
# ensure_table — schema evolution
# ──────────────────────────────────────────────────────────────

class TestEnsureTableEvolution:

    def test_no_alter_when_no_new_columns(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = True
        # Simulate all columns already exist
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
            {"COLUMN_NAME": "PLAN_NAME"},
        ]
        mgr.ensure_table(simple_schema, entity_name="PLAN")
        mock_client.execute_ddl.assert_not_called()

    def test_alter_called_for_new_column(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = True
        # Simulate only plan_id already exists
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
        ]
        mgr.ensure_table(simple_schema, entity_name="PLAN")
        mock_client.execute_ddl.assert_called_once()
        ddl = mock_client.execute_ddl.call_args[0][0].upper()
        assert "ADD COLUMN" in ddl
        assert "PLAN_NAME" in ddl

    def test_alter_ddl_for_each_new_column(self, mgr, mock_client):
        schema = ParsedSchema(
            table_name = "T",
            columns    = [
                ColumnSchema("col_a", "VARCHAR(50)",  is_nullable=True, null_pct=0.0),
                ColumnSchema("col_b", "VARCHAR(50)",  is_nullable=True, null_pct=0.0),
                ColumnSchema("col_c", "NUMBER(18,0)", is_nullable=True, null_pct=0.0),
            ],
            row_count=10,
        )
        mock_client.table_exists.return_value = True
        mock_client.get_table_columns.return_value = []   # all columns are new
        mgr.ensure_table(schema, entity_name=None)
        assert mock_client.execute_ddl.call_count == 3

    def test_dry_run_no_alter_executed(self, mgr, mock_client, simple_schema):
        mock_client.table_exists.return_value = True
        mock_client.get_table_columns.return_value = []
        mgr.ensure_table(simple_schema, entity_name="PLAN", dry_run=True)
        mock_client.execute_ddl.assert_not_called()


# ──────────────────────────────────────────────────────────────
# generate_ddl_preview
# ──────────────────────────────────────────────────────────────

class TestGenerateDDLPreview:

    def test_returns_string(self, mgr, simple_schema):
        preview = mgr.generate_ddl_preview(simple_schema, entity_name="PLAN")
        assert isinstance(preview, str)

    def test_contains_create_table(self, mgr, simple_schema):
        preview = mgr.generate_ddl_preview(simple_schema, entity_name="PLAN")
        assert "CREATE TABLE" in preview

    def test_contains_all_user_columns(self, mgr, simple_schema):
        preview = mgr.generate_ddl_preview(simple_schema, entity_name="PLAN")
        assert "PLAN_ID" in preview
        assert "PLAN_NAME" in preview

    def test_contains_framework_metadata_columns(self, mgr, simple_schema):
        preview = mgr.generate_ddl_preview(simple_schema, entity_name="PLAN").upper()
        for col in _FRAMEWORK_COLUMN_NAMES:
            assert col.upper() in preview

    def test_does_not_call_snowflake(self, mgr, mock_client, simple_schema):
        mgr.generate_ddl_preview(simple_schema, entity_name="PLAN")
        mock_client.execute_ddl.assert_not_called()
        mock_client.table_exists.assert_not_called()
