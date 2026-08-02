"""
tests/test_entity_resolver.py

Unit tests for framework/silver/entity_resolver.py

Tests entity detection, Silver table resolution, existence checks,
and unmapped column identification — all with mocked dependencies.
"""

from unittest.mock import MagicMock

import pytest

from framework.common.mapping_engine import (
    ColumnMapping,
    EntityConfig,
    MappingEngine,
)
from framework.silver.entity_resolver import EntityResolution, EntityResolver


# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────

def _make_entity(name: str, keywords: list[str], silver_table: str) -> EntityConfig:
    return EntityConfig(
        name               = name,
        silver_table       = silver_table,
        description        = "",
        detection_keywords = keywords,
        match_threshold    = 2,
        primary_key        = f"{name.lower()}_id",
        required_columns   = [f"{name.lower()}_id"],
    )


def _make_mapping(entity: str, src: str, tgt: str) -> ColumnMapping:
    return ColumnMapping(
        entity_name      = entity,
        source_column    = src,
        target_column    = tgt,
        target_data_type = "VARCHAR(100)",
        transform_expr   = None,
        is_nullable      = True,
    )


def _make_engine(
    entities: list[EntityConfig],
    mappings: dict[str, list[ColumnMapping]],
) -> MappingEngine:
    engine = MappingEngine(snowflake_client=None, use_db=False)
    for e in entities:
        engine._entity_cache[e.name.upper()] = e
    engine._b2s_cache = {k.upper(): v for k, v in mappings.items()}
    engine._loaded.update(["entities", "b2s"])
    return engine


@pytest.fixture
def plan_entity() -> EntityConfig:
    return _make_entity(
        "PLAN",
        ["plan_id", "plan_name", "plan_type", "effective_date"],
        "LAKEHOUSE_DB.SILVER.PLAN",
    )


@pytest.fixture
def sponsor_entity() -> EntityConfig:
    return _make_entity(
        "PLAN_SPONSOR",
        ["sponsor_id", "sponsor_name", "ein"],
        "LAKEHOUSE_DB.SILVER.PLAN_SPONSOR",
    )


@pytest.fixture
def plan_mappings(plan_entity) -> list[ColumnMapping]:
    return [
        _make_mapping("PLAN", "plan_id",        "PLAN_ID"),
        _make_mapping("PLAN", "plan_name",       "PLAN_NAME"),
        _make_mapping("PLAN", "plan_type",       "PLAN_TYPE"),
        _make_mapping("PLAN", "effective_date",  "EFFECTIVE_DATE"),
    ]


@pytest.fixture
def mock_client() -> MagicMock:
    client = MagicMock()
    client.table_exists.return_value = True
    return client


@pytest.fixture
def resolver(mock_client, plan_entity, plan_mappings) -> EntityResolver:
    engine = _make_engine(
        entities = [plan_entity],
        mappings = {"PLAN": plan_mappings},
    )
    return EntityResolver(
        snowflake_client = mock_client,
        mapping_engine   = engine,
    )


# ──────────────────────────────────────────────────────────────
# resolve()
# ──────────────────────────────────────────────────────────────

class TestResolve:

    def test_returns_list(self, resolver):
        cols   = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result = resolver.resolve("RAW_PLAN", cols)
        assert isinstance(result, list)

    def test_detects_plan_entity(self, resolver):
        cols   = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result = resolver.resolve("RAW_PLAN", cols)
        entity_names = [r.entity_name for r in result]
        assert "PLAN" in entity_names

    def test_returns_empty_for_unknown_columns(self, resolver):
        cols   = ["foo", "bar", "baz"]
        result = resolver.resolve("RAW_UNKNOWN", cols)
        assert result == []

    def test_silver_table_fully_qualified(self, resolver):
        cols   = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result = resolver.resolve("RAW_PLAN", cols)
        assert result[0].silver_table == "LAKEHOUSE_DB.SILVER.PLAN"

    def test_silver_table_simple_name(self, resolver):
        cols   = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result = resolver.resolve("RAW_PLAN", cols)
        assert result[0].silver_table_simple == "PLAN"

    def test_silver_table_exists_true(self, mock_client, plan_entity, plan_mappings):
        mock_client.table_exists.return_value = True
        engine   = _make_engine([plan_entity], {"PLAN": plan_mappings})
        resolver = EntityResolver(mock_client, engine)
        cols     = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result   = resolver.resolve("RAW_PLAN", cols)
        assert result[0].silver_table_exists is True

    def test_silver_table_exists_false_when_new(self, mock_client, plan_entity, plan_mappings):
        mock_client.table_exists.return_value = False
        engine   = _make_engine([plan_entity], {"PLAN": plan_mappings})
        resolver = EntityResolver(mock_client, engine)
        cols     = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result   = resolver.resolve("RAW_PLAN", cols)
        assert result[0].silver_table_exists is False
        assert result[0].is_new_table is True

    def test_column_mappings_populated(self, resolver):
        cols   = ["plan_id", "plan_name", "plan_type", "effective_date"]
        result = resolver.resolve("RAW_PLAN", cols)
        assert len(result[0].column_mappings) > 0

    def test_unmapped_columns_identified(self, resolver):
        # extra_col is not in plan_mappings
        cols   = ["plan_id", "plan_name", "plan_type", "effective_date", "extra_col"]
        result = resolver.resolve("RAW_PLAN", cols)
        assert "extra_col" in result[0].unmapped_columns

    def test_framework_meta_columns_not_in_unmapped(self, resolver):
        cols   = ["plan_id", "plan_name", "_ingest_id", "_source_file"]
        result = resolver.resolve("RAW_PLAN", cols)
        unmapped = result[0].unmapped_columns if result else []
        assert "_ingest_id" not in unmapped
        assert "_source_file" not in unmapped

    def test_multiple_entities_detected(self, mock_client, plan_entity, sponsor_entity, plan_mappings):
        sponsor_mappings = [
            _make_mapping("PLAN_SPONSOR", "sponsor_id",   "SPONSOR_ID"),
            _make_mapping("PLAN_SPONSOR", "sponsor_name", "SPONSOR_NAME"),
            _make_mapping("PLAN_SPONSOR", "ein",          "EIN"),
        ]
        engine = _make_engine(
            [plan_entity, sponsor_entity],
            {"PLAN": plan_mappings, "PLAN_SPONSOR": sponsor_mappings},
        )
        resolver = EntityResolver(mock_client, engine)

        cols = [
            "plan_id", "plan_name", "plan_type", "effective_date",
            "sponsor_id", "sponsor_name", "ein",
        ]
        result = resolver.resolve("RAW_MIXED", cols)
        names  = [r.entity_name for r in result]
        assert "PLAN" in names
        assert "PLAN_SPONSOR" in names


# ──────────────────────────────────────────────────────────────
# resolve_by_entity_name()
# ──────────────────────────────────────────────────────────────

class TestResolveByEntityName:

    def test_returns_resolution_for_known_entity(self, resolver):
        result = resolver.resolve_by_entity_name(
            "RAW_PLAN", "PLAN", ["plan_id", "plan_name"]
        )
        assert result is not None
        assert result.entity_name == "PLAN"

    def test_returns_none_for_unknown_entity(self, resolver):
        result = resolver.resolve_by_entity_name(
            "RAW_PLAN", "UNKNOWN_ENTITY", []
        )
        assert result is None

    def test_case_insensitive_lookup(self, resolver):
        result = resolver.resolve_by_entity_name(
            "RAW_PLAN", "plan", ["plan_id"]
        )
        assert result is not None


# ──────────────────────────────────────────────────────────────
# EntityResolution properties
# ──────────────────────────────────────────────────────────────

class TestEntityResolutionProperties:

    def test_is_new_table_true_when_not_exists(self):
        res = EntityResolution(
            bronze_table        = "RAW_PLAN",
            entity_name         = "PLAN",
            silver_table        = "LAKEHOUSE_DB.SILVER.PLAN",
            silver_table_simple = "PLAN",
            silver_table_exists = False,
        )
        assert res.is_new_table is True

    def test_is_new_table_false_when_exists(self):
        res = EntityResolution(
            bronze_table        = "RAW_PLAN",
            entity_name         = "PLAN",
            silver_table        = "LAKEHOUSE_DB.SILVER.PLAN",
            silver_table_simple = "PLAN",
            silver_table_exists = True,
        )
        assert res.is_new_table is False

    def test_mapped_column_names_list(self):
        mappings = [
            _make_mapping("PLAN", "plan_id",   "PLAN_ID"),
            _make_mapping("PLAN", "plan_name", "PLAN_NAME"),
        ]
        res = EntityResolution(
            bronze_table        = "RAW_PLAN",
            entity_name         = "PLAN",
            silver_table        = "LAKEHOUSE_DB.SILVER.PLAN",
            silver_table_simple = "PLAN",
            silver_table_exists = True,
            column_mappings     = mappings,
        )
        assert "plan_id" in res.mapped_column_names
        assert "plan_name" in res.mapped_column_names
