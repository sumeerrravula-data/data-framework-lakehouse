"""
framework/common/mapping_engine.py

Loads and serves the column-mapping configuration that drives
all layer transformations.

Priority order (highest wins):
  1. Live Snowflake CONFIG schema tables  (runtime)
  2. Local YAML files in config/           (bootstrap / fallback)

This design means the framework works before Snowflake is
bootstrapped (using YAML), and graduates to DB-driven config
once the CONFIG tables are populated.

Usage:
    from framework.common.mapping_engine import MappingEngine

    engine = MappingEngine(snowflake_client=client)
    b2s    = engine.get_bronze_to_silver_mappings("PLAN")
    s2g    = engine.get_silver_to_gold_mappings("PLAN")
    rules  = engine.get_quarantine_rules("PLAN")
    entity = engine.get_entity("PLAN")
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from framework.common.logger import get_logger
from framework.common.snowflake_client import SnowflakeClient, SnowflakeClientError

log = get_logger(__name__)

# ──────────────────────────────────────────────────────────────
# Default YAML config paths
# ──────────────────────────────────────────────────────────────
_CONFIG_DIR = Path(os.getenv("CONFIG_DIR", "config"))
_ENTITY_REGISTRY_YAML      = _CONFIG_DIR / "entity_registry.yaml"
_QUARANTINE_RULES_YAML     = _CONFIG_DIR / "quarantine_rules.yaml"
_BRONZE_TO_SILVER_YAML     = _CONFIG_DIR / "mapping_tables" / "bronze_to_silver.yaml"
_SILVER_TO_GOLD_YAML       = _CONFIG_DIR / "mapping_tables" / "silver_to_gold.yaml"


# ──────────────────────────────────────────────────────────────
# Dataclasses — typed representations of config rows
# ──────────────────────────────────────────────────────────────

@dataclass
class EntityConfig:
    name: str
    silver_table: str
    description: str
    detection_keywords: list[str]
    match_threshold: int
    primary_key: str
    required_columns: list[str]


@dataclass
class ColumnMapping:
    entity_name: str
    source_column: str
    target_column: str
    target_data_type: str
    transform_expr: str | None
    is_nullable: bool


@dataclass
class GoldMapping:
    silver_entity: str
    silver_column: str
    gold_table: str
    gold_column: str
    aggregation_rule: str


@dataclass
class QuarantineRule:
    rule_id: int
    entity_name: str        # "*" means applies to all entities
    column_name: str        # "*" means row-level rule
    rule_type: str          # null_check | range | regex | referential | custom
    rule_expression: str
    severity: str           # ERROR | WARNING
    action: str             # QUARANTINE | WARN | REJECT
    error_message: str
    is_active: bool


# ──────────────────────────────────────────────────────────────
# MappingEngine
# ──────────────────────────────────────────────────────────────

class MappingEngine:
    """
    Resolves column mappings, entity configs, and quarantine rules
    from either Snowflake CONFIG tables or local YAML fallback.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient | None = None,
        use_db: bool = True,
    ) -> None:
        """
        Args:
            snowflake_client: An active SnowflakeClient instance.
                              Pass None to force YAML-only mode.
            use_db:           Set False to always use YAML (useful for tests).
        """
        self._client  = snowflake_client
        self._use_db  = use_db and snowflake_client is not None

        # In-memory caches — populated lazily
        self._entity_cache:   dict[str, EntityConfig]    = {}
        self._b2s_cache:      dict[str, list[ColumnMapping]] = {}
        self._s2g_cache:      dict[str, list[GoldMapping]]   = {}
        self._rules_cache:    dict[str, list[QuarantineRule]] = {}
        self._loaded:         set[str] = set()

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def get_entity(self, entity_name: str) -> EntityConfig | None:
        """Return the EntityConfig for the given entity name, or None."""
        self._ensure_entities_loaded()
        return self._entity_cache.get(entity_name.upper())

    def get_all_entities(self) -> list[EntityConfig]:
        """Return all registered entities."""
        self._ensure_entities_loaded()
        return list(self._entity_cache.values())

    def get_bronze_to_silver_mappings(self, entity_name: str) -> list[ColumnMapping]:
        """Return Bronze→Silver column mappings for the given entity."""
        self._ensure_b2s_loaded()
        return self._b2s_cache.get(entity_name.upper(), [])

    def get_silver_to_gold_mappings(self, entity_name: str) -> list[GoldMapping]:
        """Return Silver→Gold column mappings for the given entity."""
        self._ensure_s2g_loaded()
        return self._s2g_cache.get(entity_name.upper(), [])

    def get_quarantine_rules(self, entity_name: str) -> list[QuarantineRule]:
        """
        Return active quarantine rules that apply to the given entity.
        Includes both entity-specific rules and wildcard ('*') rules.
        """
        self._ensure_rules_loaded()
        entity_key = entity_name.upper()
        specific   = self._rules_cache.get(entity_key, [])
        wildcard   = self._rules_cache.get("*", [])
        return [r for r in specific + wildcard if r.is_active]

    def detect_entities(self, columns: list[str]) -> list[EntityConfig]:
        """
        Detect which entities are present in a file based on its column headers.

        Args:
            columns: List of column names from the incoming file (case-insensitive).

        Returns:
            List of matched EntityConfig objects, ordered by match score descending.
        """
        self._ensure_entities_loaded()
        cols_lower  = {c.lower().strip() for c in columns}
        matches: list[tuple[int, EntityConfig]] = []

        for entity in self._entity_cache.values():
            keywords     = {k.lower() for k in entity.detection_keywords}
            match_count  = len(cols_lower & keywords)
            if match_count >= entity.match_threshold:
                matches.append((match_count, entity))
                log.debug(
                    "Entity detected: {entity} (matched {n}/{total} keywords)",
                    entity=entity.name,
                    n=match_count,
                    total=len(keywords),
                )

        matches.sort(key=lambda t: t[0], reverse=True)
        return [e for _, e in matches]

    # ──────────────────────────────────────────────────────────
    # Internal loaders — DB first, YAML fallback
    # ──────────────────────────────────────────────────────────

    def _ensure_entities_loaded(self) -> None:
        if "entities" in self._loaded:
            return
        if self._use_db:
            try:
                self._load_entities_from_db()
                self._loaded.add("entities")
                return
            except SnowflakeClientError as exc:
                log.warning("DB entity load failed ({exc}), falling back to YAML.", exc=exc)
        self._load_entities_from_yaml()
        self._loaded.add("entities")

    def _ensure_b2s_loaded(self) -> None:
        if "b2s" in self._loaded:
            return
        if self._use_db:
            try:
                self._load_b2s_from_db()
                self._loaded.add("b2s")
                return
            except SnowflakeClientError as exc:
                log.warning("DB B2S load failed ({exc}), falling back to YAML.", exc=exc)
        self._load_b2s_from_yaml()
        self._loaded.add("b2s")

    def _ensure_s2g_loaded(self) -> None:
        if "s2g" in self._loaded:
            return
        if self._use_db:
            try:
                self._load_s2g_from_db()
                self._loaded.add("s2g")
                return
            except SnowflakeClientError as exc:
                log.warning("DB S2G load failed ({exc}), falling back to YAML.", exc=exc)
        self._load_s2g_from_yaml()
        self._loaded.add("s2g")

    def _ensure_rules_loaded(self) -> None:
        if "rules" in self._loaded:
            return
        if self._use_db:
            try:
                self._load_rules_from_db()
                self._loaded.add("rules")
                return
            except SnowflakeClientError as exc:
                log.warning("DB rules load failed ({exc}), falling back to YAML.", exc=exc)
        self._load_rules_from_yaml()
        self._loaded.add("rules")

    # ──────────────────────────────────────────────────────────
    # DB loaders
    # ──────────────────────────────────────────────────────────

    def _load_entities_from_db(self) -> None:
        rows = self._client.execute_query(
            "SELECT * FROM LAKEHOUSE_DB.CONFIG.ENTITY_REGISTRY WHERE IS_ACTIVE = TRUE"
        )
        for r in rows:
            ec = EntityConfig(
                name               = r["ENTITY_NAME"].upper(),
                silver_table       = r["SILVER_TABLE_NAME"],
                description        = "",
                detection_keywords = [k.strip() for k in r["DETECTION_KEYWORDS"].split(",")],
                match_threshold    = 2,
                primary_key        = "",
                required_columns   = [],
            )
            self._entity_cache[ec.name] = ec
        log.info("Loaded {n} entities from Snowflake CONFIG.", n=len(self._entity_cache))

    def _load_b2s_from_db(self) -> None:
        rows = self._client.execute_query(
            "SELECT * FROM LAKEHOUSE_DB.CONFIG.BRONZE_TO_SILVER_MAPPING WHERE IS_ACTIVE = TRUE"
        )
        for r in rows:
            key = r["ENTITY_NAME"].upper()
            cm  = ColumnMapping(
                entity_name      = key,
                source_column    = r["SOURCE_COLUMN"],
                target_column    = r["TARGET_COLUMN"],
                target_data_type = r["TARGET_DATA_TYPE"],
                transform_expr   = r.get("TRANSFORM_EXPR"),
                is_nullable      = r.get("IS_NULLABLE", True),
            )
            self._b2s_cache.setdefault(key, []).append(cm)
        log.info("Loaded Bronze→Silver mappings from Snowflake CONFIG.")

    def _load_s2g_from_db(self) -> None:
        rows = self._client.execute_query(
            "SELECT * FROM LAKEHOUSE_DB.CONFIG.SILVER_TO_GOLD_MAPPING WHERE IS_ACTIVE = TRUE"
        )
        for r in rows:
            key = r["SILVER_ENTITY"].upper()
            gm  = GoldMapping(
                silver_entity    = key,
                silver_column    = r["SILVER_COLUMN"],
                gold_table       = r["GOLD_TABLE"],
                gold_column      = r["GOLD_COLUMN"],
                aggregation_rule = r.get("AGGREGATION_RULE", "NONE"),
            )
            self._s2g_cache.setdefault(key, []).append(gm)
        log.info("Loaded Silver→Gold mappings from Snowflake CONFIG.")

    def _load_rules_from_db(self) -> None:
        rows = self._client.execute_query(
            "SELECT * FROM LAKEHOUSE_DB.CONFIG.QUARANTINE_RULES WHERE IS_ACTIVE = TRUE"
        )
        for r in rows:
            key = r["ENTITY_NAME"].upper()
            qr  = QuarantineRule(
                rule_id        = r["RULE_ID"],
                entity_name    = key,
                column_name    = r["COLUMN_NAME"],
                rule_type      = r["RULE_TYPE"],
                rule_expression= r["RULE_EXPRESSION"],
                severity       = r.get("SEVERITY", "ERROR"),
                action         = r.get("ACTION", "QUARANTINE"),
                error_message  = r.get("ERROR_MESSAGE", ""),
                is_active      = True,
            )
            self._rules_cache.setdefault(key, []).append(qr)
        log.info("Loaded quarantine rules from Snowflake CONFIG.")

    # ──────────────────────────────────────────────────────────
    # YAML loaders
    # ──────────────────────────────────────────────────────────

    @staticmethod
    def _load_yaml(path: Path) -> dict[str, Any]:
        if not path.exists():
            raise FileNotFoundError(f"Config file not found: {path}")
        with path.open("r") as fh:
            return yaml.safe_load(fh) or {}

    def _load_entities_from_yaml(self) -> None:
        data = self._load_yaml(_ENTITY_REGISTRY_YAML)
        for e in data.get("entities", []):
            ec = EntityConfig(
                name               = e["name"].upper(),
                silver_table       = e["silver_table"],
                description        = e.get("description", ""),
                detection_keywords = e.get("detection_keywords", []),
                match_threshold    = e.get("match_threshold", 2),
                primary_key        = e.get("primary_key", ""),
                required_columns   = e.get("required_columns", []),
            )
            self._entity_cache[ec.name] = ec
        log.info("Loaded {n} entities from YAML.", n=len(self._entity_cache))

    def _load_b2s_from_yaml(self) -> None:
        data = self._load_yaml(_BRONZE_TO_SILVER_YAML)
        for m in data.get("mappings", []):
            key = m["entity_name"].upper()
            cm  = ColumnMapping(
                entity_name      = key,
                source_column    = m["source_column"],
                target_column    = m["target_column"],
                target_data_type = m["target_data_type"],
                transform_expr   = m.get("transform_expr"),
                is_nullable      = m.get("is_nullable", True),
            )
            self._b2s_cache.setdefault(key, []).append(cm)
        log.info("Loaded Bronze→Silver mappings from YAML.")

    def _load_s2g_from_yaml(self) -> None:
        data = self._load_yaml(_SILVER_TO_GOLD_YAML)
        for m in data.get("mappings", []):
            key = m["silver_entity"].upper()
            gm  = GoldMapping(
                silver_entity    = key,
                silver_column    = m["silver_column"],
                gold_table       = m["gold_table"],
                gold_column      = m["gold_column"],
                aggregation_rule = m.get("aggregation_rule", "NONE"),
            )
            self._s2g_cache.setdefault(key, []).append(gm)
        log.info("Loaded Silver→Gold mappings from YAML.")

    def _load_rules_from_yaml(self) -> None:
        data = self._load_yaml(_QUARANTINE_RULES_YAML)
        for r in data.get("rules", []):
            key = r["entity_name"].upper()
            qr  = QuarantineRule(
                rule_id        = r["rule_id"],
                entity_name    = key,
                column_name    = r["column_name"],
                rule_type      = r["rule_type"],
                rule_expression= r["rule_expression"],
                severity       = r.get("severity", "ERROR"),
                action         = r.get("action", "QUARANTINE"),
                error_message  = r.get("error_message", ""),
                is_active      = r.get("is_active", True),
            )
            self._rules_cache.setdefault(key, []).append(qr)
        log.info("Loaded quarantine rules from YAML.")
