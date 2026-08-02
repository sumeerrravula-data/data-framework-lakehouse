"""
framework/silver/entity_resolver.py

Resolves which Silver tables a Bronze table's data should flow into.

Given a Bronze table name (e.g. RAW_PLAN) or a raw DataFrame's column
headers, this module:
  1. Looks up the entity in the MappingEngine entity registry
  2. Returns the target Silver table name from the registry
  3. Reports whether that Silver table already exists in Snowflake
  4. Returns the column mappings needed to transform Bronze → Silver

This is the decision layer that drives whether dbt needs to create a
new Silver model or merge data into an existing one.

Usage:
    from framework.silver.entity_resolver import EntityResolver

    resolver   = EntityResolver(snowflake_client=client, mapping_engine=engine)
    resolution = resolver.resolve(bronze_table="RAW_PLAN", columns=df.columns)

    resolution.entity_name          # "PLAN"
    resolution.silver_table         # "LAKEHOUSE_DB.SILVER.PLAN"
    resolution.silver_table_exists  # True / False
    resolution.column_mappings      # list[ColumnMapping]
"""

from __future__ import annotations

from dataclasses import dataclass, field

from framework.common.logger import get_logger
from framework.common.mapping_engine import ColumnMapping, EntityConfig, MappingEngine
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)

_SILVER_SCHEMA = "SILVER"
_DATABASE      = "LAKEHOUSE_DB"


@dataclass
class EntityResolution:
    """Result of resolving a Bronze table to its Silver destination(s)."""
    bronze_table:        str
    entity_name:         str
    silver_table:        str                      # fully-qualified
    silver_table_simple: str                      # unqualified, e.g. PLAN
    silver_table_exists: bool
    column_mappings:     list[ColumnMapping]      = field(default_factory=list)
    unmapped_columns:    list[str]                = field(default_factory=list)
    entity_config:       EntityConfig | None      = None

    @property
    def is_new_table(self) -> bool:
        return not self.silver_table_exists

    @property
    def mapped_column_names(self) -> list[str]:
        return [m.source_column for m in self.column_mappings]


class EntityResolverError(Exception):
    """Raised when entity resolution cannot be completed."""


class EntityResolver:
    """
    Maps a Bronze table / column list to its Silver target(s).

    Args:
        snowflake_client: Active SnowflakeClient for table existence checks.
        mapping_engine:   MappingEngine that provides entity and column mappings.
        database:         Snowflake database name.
        silver_schema:    Silver schema name.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        mapping_engine: MappingEngine,
        database: str      = _DATABASE,
        silver_schema: str = _SILVER_SCHEMA,
    ) -> None:
        self._client  = snowflake_client
        self._engine  = mapping_engine
        self._db      = database.upper()
        self._schema  = silver_schema.upper()

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def resolve(
        self,
        bronze_table: str,
        columns: list[str],
    ) -> list[EntityResolution]:
        """
        Resolve all entities detected in a Bronze table's columns.

        A single Bronze table can contain columns from multiple entities
        (e.g. a flat file with both Plan and PlanSponsor columns).
        Each detected entity gets its own EntityResolution.

        Args:
            bronze_table: Unqualified Bronze table name (e.g. RAW_PLAN).
            columns:      List of column names in the Bronze table.

        Returns:
            List of EntityResolution objects, one per detected entity.
            Returns an empty list if no known entities are detected.
        """
        entities = self._engine.detect_entities(columns)

        if not entities:
            log.warning(
                "No known entities detected in Bronze table {tbl}. "
                "Columns: {cols}",
                tbl=bronze_table,
                cols=columns[:10],
            )
            return []

        resolutions: list[EntityResolution] = []
        for entity in entities:
            res = self._resolve_entity(bronze_table, entity, columns)
            resolutions.append(res)

        return resolutions

    def resolve_by_entity_name(
        self,
        bronze_table: str,
        entity_name: str,
        columns: list[str],
    ) -> EntityResolution | None:
        """
        Resolve a specific named entity without running detection.
        Useful when the entity is known upfront.

        Args:
            bronze_table: Source Bronze table name.
            entity_name:  Upper-case entity name (e.g. "PLAN").
            columns:      Column list for unmapped column detection.

        Returns:
            EntityResolution, or None if entity is not in registry.
        """
        entity = self._engine.get_entity(entity_name)
        if not entity:
            log.warning(
                "Entity '{name}' not found in registry.",
                name=entity_name,
            )
            return None
        return self._resolve_entity(bronze_table, entity, columns)

    # ──────────────────────────────────────────────────────────
    # Internal
    # ──────────────────────────────────────────────────────────

    def _resolve_entity(
        self,
        bronze_table: str,
        entity: EntityConfig,
        columns: list[str],
    ) -> EntityResolution:
        """Build an EntityResolution for one entity."""
        # Silver table — use registry value or default to SCHEMA.ENTITY_NAME
        silver_fq     = entity.silver_table
        silver_simple = silver_fq.split(".")[-1].upper()

        # Check existence
        exists = self._client.table_exists(self._schema, silver_simple)

        # Column mappings for this entity
        mappings = self._engine.get_bronze_to_silver_mappings(entity.name)

        # Find Bronze columns that have no mapping entry
        mapped_src_cols = {m.source_column.lower() for m in mappings}
        cols_lower      = {c.lower() for c in columns}
        unmapped        = sorted(
            c for c in cols_lower
            if c not in mapped_src_cols
            and not c.startswith("_")   # exclude framework metadata cols
        )

        if unmapped:
            log.info(
                "Entity {entity}: {n} unmapped Bronze column(s): {cols}",
                entity  = entity.name,
                n       = len(unmapped),
                cols    = unmapped,
            )

        log.info(
            "Resolved entity={entity}  silver={silver}  exists={exists}  "
            "mappings={n_mapped}  unmapped={n_unmapped}",
            entity    = entity.name,
            silver    = silver_fq,
            exists    = exists,
            n_mapped  = len(mappings),
            n_unmapped = len(unmapped),
        )

        return EntityResolution(
            bronze_table        = bronze_table,
            entity_name         = entity.name,
            silver_table        = silver_fq,
            silver_table_simple = silver_simple,
            silver_table_exists = exists,
            column_mappings     = mappings,
            unmapped_columns    = unmapped,
            entity_config       = entity,
        )
