"""
tests/test_silver_schema_manager.py

Unit tests for framework/silver/schema_manager.py

Tests Silver table DDL generation, schema evolution, and
dbt model stub file generation — all with mocked Snowflake
and a temporary directory for dbt stubs.
"""

import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from framework.common.mapping_engine import ColumnMapping, EntityConfig, MappingEngine
from framework.silver.entity_resolver import EntityResolution
from framework.silver.schema_manager import SilverSchemaManager, _AUDIT_COLUMN_NAMES


# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────

def _make_mapping(src: str, tgt: str, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(
        entity_name      = "PLAN",
        source_column    = src,
        target_column    = tgt,
        target_data_type = "VARCHAR(100)",
        transform_expr   = None,
        is_nullable      = nullable,
    )


def _make_resolution(
    entity_name: str = "PLAN",
    exists: bool     = False,
    mappings: list[ColumnMapping] | None = None,
) -> EntityResolution:
    if mappings is None:
        mappings = [
            _make_mapping("plan_id",   "PLAN_ID",   nullable=False),
            _make_mapping("plan_name", "PLAN_NAME", nullable=True),
        ]
    entity_cfg = EntityConfig(
        name               = entity_name,
        silver_table       = f"LAKEHOUSE_DB.SILVER.{entity_name}",
        description        = "",
        detection_keywords = [],
        match_threshold    = 2,
        primary_key        = f"{entity_name.lower()}_id",
        required_columns   = [],
    )
    return EntityResolution(
        bronze_table        = f"RAW_{entity_name}",
        entity_name         = entity_name,
        silver_table        = f"LAKEHOUSE_DB.SILVER.{entity_name}",
        silver_table_simple = entity_name,
        silver_table_exists = exists,
        column_mappings     = mappings,
        entity_config       = entity_cfg,
    )


@pytest.fixture
def mock_client() -> MagicMock:
    client = MagicMock()
    client.get_table_columns.return_value = []
    return client


@pytest.fixture
def mock_engine() -> MagicMock:
    return MagicMock(spec=MappingEngine)


@pytest.fixture
def tmp_dbt_dir(tmp_path: Path) -> Path:
    silver_dir = tmp_path / "models" / "silver"
    silver_dir.mkdir(parents=True)
    return silver_dir


@pytest.fixture
def mgr(mock_client, mock_engine, tmp_dbt_dir) -> SilverSchemaManager:
    return SilverSchemaManager(
        snowflake_client = mock_client,
        mapping_engine   = mock_engine,
        database         = "LAKEHOUSE_DB",
        schema           = "SILVER",
        dbt_models_dir   = tmp_dbt_dir,
    )


# ──────────────────────────────────────────────────────────────
# ensure_table — new table
# ──────────────────────────────────────────────────────────────

class TestEnsureTableNew:

    def test_execute_ddl_called_for_new_table(self, mgr, mock_client):
        res = _make_resolution(exists=False)
        mgr.ensure_table(res)
        mock_client.execute_ddl.assert_called_once()

    def test_ddl_contains_create_table(self, mgr, mock_client):
        res = _make_resolution(exists=False)
        mgr.ensure_table(res)
        ddl = mock_client.execute_ddl.call_args[0][0]
        assert "CREATE TABLE" in ddl

    def test_ddl_contains_business_columns(self, mgr, mock_client):
        res = _make_resolution(exists=False)
        mgr.ensure_table(res)
        ddl = mock_client.execute_ddl.call_args[0][0].upper()
        assert "PLAN_ID" in ddl
        assert "PLAN_NAME" in ddl

    def test_ddl_contains_audit_columns(self, mgr, mock_client):
        res = _make_resolution(exists=False)
        mgr.ensure_table(res)
        ddl = mock_client.execute_ddl.call_args[0][0].upper()
        for col in _AUDIT_COLUMN_NAMES:
            assert col.upper() in ddl

    def test_ddl_contains_not_null_for_required_column(self, mgr, mock_client):
        res = _make_resolution(exists=False)
        mgr.ensure_table(res)
        ddl = mock_client.execute_ddl.call_args[0][0].upper()
        # plan_id is NOT NULL
        assert "NOT NULL" in ddl

    def test_dry_run_skips_execute_ddl(self, mgr, mock_client):
        res = _make_resolution(exists=False)
        mgr.ensure_table(res, dry_run=True)
        mock_client.execute_ddl.assert_not_called()

    def test_returns_true_for_new_table(self, mgr):
        res = _make_resolution(exists=False)
        assert mgr.ensure_table(res) is True


# ──────────────────────────────────────────────────────────────
# ensure_table — schema evolution
# ──────────────────────────────────────────────────────────────

class TestEnsureTableEvolution:

    def test_no_alter_when_all_columns_exist(self, mgr, mock_client):
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
            {"COLUMN_NAME": "PLAN_NAME"},
        ]
        res = _make_resolution(exists=True)
        result = mgr.ensure_table(res)
        mock_client.execute_ddl.assert_not_called()
        assert result is False

    def test_alter_called_for_new_column(self, mgr, mock_client):
        # Only PLAN_ID already exists; PLAN_NAME is new
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
        ]
        res = _make_resolution(exists=True)
        mgr.ensure_table(res)
        mock_client.execute_ddl.assert_called_once()
        ddl = mock_client.execute_ddl.call_args[0][0].upper()
        assert "ADD COLUMN" in ddl
        assert "PLAN_NAME" in ddl

    def test_alter_not_called_for_audit_columns(self, mgr, mock_client):
        """Audit columns should never trigger an ALTER."""
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
            {"COLUMN_NAME": "PLAN_NAME"},
        ]
        # Add audit column to mappings — should still not alter
        res = _make_resolution(
            exists   = True,
            mappings = [
                _make_mapping("plan_id",         "PLAN_ID"),
                _make_mapping("plan_name",        "PLAN_NAME"),
                _make_mapping("silver_id",        "SILVER_ID"),    # audit col
            ],
        )
        mgr.ensure_table(res)
        mock_client.execute_ddl.assert_not_called()

    def test_dry_run_no_alter_executed(self, mgr, mock_client):
        mock_client.get_table_columns.return_value = []
        res = _make_resolution(exists=True)
        mgr.ensure_table(res, dry_run=True)
        mock_client.execute_ddl.assert_not_called()

    def test_returns_true_when_columns_added(self, mgr, mock_client):
        mock_client.get_table_columns.return_value = []
        res = _make_resolution(exists=True)
        assert mgr.ensure_table(res) is True

    def test_returns_false_when_no_change(self, mgr, mock_client):
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
            {"COLUMN_NAME": "PLAN_NAME"},
        ]
        res = _make_resolution(exists=True)
        assert mgr.ensure_table(res) is False


# ──────────────────────────────────────────────────────────────
# generate_ddl_preview
# ──────────────────────────────────────────────────────────────

class TestGenerateDDLPreview:

    def test_returns_string(self, mgr):
        res     = _make_resolution()
        preview = mgr.generate_ddl_preview(res)
        assert isinstance(preview, str)

    def test_contains_create_table(self, mgr):
        res     = _make_resolution()
        preview = mgr.generate_ddl_preview(res)
        assert "CREATE TABLE" in preview

    def test_contains_silver_table_name(self, mgr):
        res     = _make_resolution(entity_name="PLAN")
        preview = mgr.generate_ddl_preview(res)
        assert "LAKEHOUSE_DB.SILVER.PLAN" in preview

    def test_does_not_call_snowflake(self, mgr, mock_client):
        res = _make_resolution()
        mgr.generate_ddl_preview(res)
        mock_client.execute_ddl.assert_not_called()


# ──────────────────────────────────────────────────────────────
# dbt model stub generation
# ──────────────────────────────────────────────────────────────

class TestDbtModelStubGeneration:

    def test_stub_file_created_for_new_entity(self, mgr, mock_client, tmp_dbt_dir):
        res = _make_resolution(entity_name="PLAN", exists=False)
        mgr.ensure_table(res)
        stub_path = tmp_dbt_dir / "plan.sql"
        assert stub_path.exists()

    def test_stub_contains_entity_name(self, mgr, mock_client, tmp_dbt_dir):
        res = _make_resolution(entity_name="PLAN", exists=False)
        mgr.ensure_table(res)
        content = (tmp_dbt_dir / "plan.sql").read_text()
        assert "PLAN" in content

    def test_stub_contains_generate_silver_select_macro(self, mgr, mock_client, tmp_dbt_dir):
        res = _make_resolution(entity_name="PLAN", exists=False)
        mgr.ensure_table(res)
        content = (tmp_dbt_dir / "plan.sql").read_text()
        assert "generate_silver_select" in content

    def test_stub_not_overwritten_if_exists(self, mgr, mock_client, tmp_dbt_dir):
        stub_path = tmp_dbt_dir / "plan.sql"
        stub_path.write_text("-- custom content")
        res = _make_resolution(entity_name="PLAN", exists=False)
        mgr.ensure_table(res)
        assert stub_path.read_text() == "-- custom content"

    def test_no_stub_for_existing_table(self, mgr, mock_client, tmp_dbt_dir):
        mock_client.get_table_columns.return_value = [
            {"COLUMN_NAME": "PLAN_ID"},
            {"COLUMN_NAME": "PLAN_NAME"},
        ]
        res = _make_resolution(entity_name="NEWENTITY", exists=True)
        mgr.ensure_table(res)
        assert not (tmp_dbt_dir / "newentity.sql").exists()
