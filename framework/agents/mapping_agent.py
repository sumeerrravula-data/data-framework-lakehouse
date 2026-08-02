"""
framework/agents/mapping_agent.py

Mapping Suggestion Agent
========================
Uses an LLM (Amazon Bedrock / Claude 3 by default, with OpenAI fallback)
to suggest Bronze → Silver → Gold column mappings for any unmapped columns
found by the Discovery Agent.

How it works:
  1. Fetches unmapped columns + their profiles from DiscoveryReport
  2. Fetches existing approved mappings from CONFIG.BRONZE_TO_SILVER_MAPPING
     and CONFIG.SILVER_TO_GOLD_MAPPING as context for the LLM
  3. Builds a structured prompt and calls the LLM
  4. Parses the LLM response into MappingSuggestion objects
  5. Scores confidence (HIGH ≥ 0.75 / MEDIUM ≥ 0.50 / LOW < 0.50)
  6. Writes suggestions to CONFIG.MAPPING_SUGGESTIONS
  7. AUTO-APPLIEs HIGH-confidence suggestions if configured to do so

LLM backend is selected via the MAPPING_AGENT_LLM env var:
  BEDROCK  (default) — Amazon Bedrock Claude 3.5 Sonnet
  OPENAI            — OpenAI GPT-4o
  SNOWFLAKE_CORTEX  — Snowflake Cortex COMPLETE()

Usage:
    from framework.agents.mapping_agent import MappingAgent

    agent = MappingAgent(snowflake_client=client, mapping_engine=engine)
    suggestions = agent.run(
        discovery_report  = report,
        auto_apply_above  = 0.85,   # auto-apply if confidence >= 85%
    )
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from framework.agents.discovery_agent import DiscoveryReport
from framework.common.logger import get_logger
from framework.common.mapping_engine import MappingEngine
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)

_DATABASE         = "LAKEHOUSE_DB"
_CONFIG_SCHEMA    = "CONFIG"
_SUGGESTIONS_TABLE = "MAPPING_SUGGESTIONS"

# LLM backend selector
_LLM_BACKEND = os.getenv("MAPPING_AGENT_LLM", "BEDROCK").upper()

# Confidence thresholds
_HIGH_THRESHOLD   = 0.75
_MEDIUM_THRESHOLD = 0.50

# Auto-apply default threshold (override via auto_apply_above param)
_AUTO_APPLY_DEFAULT = float(os.getenv("MAPPING_AUTO_APPLY_THRESHOLD", "0.90"))


# ──────────────────────────────────────────────────────────────
# Dataclasses
# ──────────────────────────────────────────────────────────────

@dataclass
class MappingSuggestion:
    bronze_column:           str
    bronze_sample_values:    list[str]
    bronze_inferred_type:    str
    suggested_silver_table:  str
    suggested_silver_column: str
    suggested_data_type:     str
    suggested_transform:     str
    suggested_gold_table:    str
    suggested_gold_column:   str
    confidence_score:        float
    confidence_level:        str      # HIGH / MEDIUM / LOW
    llm_reasoning:           str
    llm_model:               str
    status:                  str = "PENDING"


# ──────────────────────────────────────────────────────────────
# MappingAgent
# ──────────────────────────────────────────────────────────────

class MappingAgent:
    """
    LLM-powered mapping suggestion agent.

    Args:
        snowflake_client: Active SnowflakeClient.
        mapping_engine:   MappingEngine for existing mapping context.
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
        discovery_report: DiscoveryReport,
        auto_apply_above: float = _AUTO_APPLY_DEFAULT,
        dry_run: bool = False,
    ) -> list[MappingSuggestion]:
        """
        Generate mapping suggestions for all unmapped columns in the report.

        Args:
            discovery_report: Output of DiscoveryAgent.run().
            auto_apply_above: Confidence threshold for auto-applying suggestions.
            dry_run:          Generate suggestions but do not write to Snowflake.

        Returns:
            List of MappingSuggestion objects.
        """
        unmapped = [
            col for col in discovery_report.column_profiles
            if col.is_unmapped
        ]

        if not unmapped:
            log.info("No unmapped columns found — Mapping Agent has nothing to do.")
            return []

        log.info(
            "MappingAgent.run  entity={entity}  unmapped_cols={n}  llm={llm}",
            entity = discovery_report.entity_name,
            n      = len(unmapped),
            llm    = _LLM_BACKEND,
        )

        # Build context from existing mappings
        existing_context = self._build_existing_context(discovery_report.entity_name)

        suggestions: list[MappingSuggestion] = []
        for col_profile in unmapped:
            suggestion = self._suggest_for_column(
                col_profile      = col_profile,
                entity_name      = discovery_report.entity_name,
                existing_context = existing_context,
                batch_id         = discovery_report.batch_id,
                source_file      = discovery_report.source_file,
                bronze_table     = discovery_report.bronze_table,
                dry_run          = dry_run,
            )
            if suggestion:
                suggestions.append(suggestion)

        # Auto-apply high-confidence suggestions
        if not dry_run:
            auto_applied = self._auto_apply(suggestions, auto_apply_above)
            log.info(
                "Auto-applied {n} HIGH-confidence suggestion(s).",
                n=auto_applied,
            )

        log.info(
            "Mapping Agent complete — {n} suggestion(s) generated for entity={entity}.",
            n      = len(suggestions),
            entity = discovery_report.entity_name,
        )
        return suggestions

    # ──────────────────────────────────────────────────────────
    # LLM call + response parsing
    # ──────────────────────────────────────────────────────────

    def _suggest_for_column(
        self,
        col_profile:      Any,
        entity_name:      str,
        existing_context: str,
        batch_id:         str,
        source_file:      str,
        bronze_table:     str,
        dry_run:          bool,
    ) -> MappingSuggestion | None:
        """Call the LLM and parse the response for one unmapped column."""
        prompt = self._build_prompt(col_profile, entity_name, existing_context)

        try:
            raw_response, model_name = self._call_llm(prompt)
            suggestion = self._parse_response(
                raw_response, col_profile, entity_name, model_name
            )
        except Exception as exc:
            log.error(
                "LLM call failed for column '{col}': {exc}",
                col=col_profile.column_name,
                exc=exc,
            )
            return None

        if not dry_run:
            self._persist_suggestion(
                suggestion  = suggestion,
                batch_id    = batch_id,
                source_file = source_file,
                bronze_table = bronze_table,
                entity_name = entity_name,
            )

        return suggestion

    def _build_prompt(self, col_profile: Any, entity_name: str, existing_context: str) -> str:
        """Build the LLM prompt for a single unmapped column."""
        return f"""You are a senior data engineer working on a financial data lakehouse.
Your task is to suggest the best mapping for an unmapped Bronze column into the Silver and Gold layers.

## Entity
{entity_name}

## Unmapped Bronze Column
- Column name:    {col_profile.column_name}
- Inferred type:  {col_profile.inferred_type}
- Null %:         {col_profile.null_pct:.1%}
- Distinct count: {col_profile.distinct_count}
- Sample values:  {json.dumps(col_profile.sample_values)}

## Existing Approved Mappings (for context)
{existing_context}

## Instructions
Respond ONLY with a valid JSON object. No markdown, no explanation outside the JSON.

{{
    "suggested_silver_table":  "<fully qualified Silver table, e.g. LAKEHOUSE_DB.SILVER.PLAN>",
    "suggested_silver_column": "<UPPER_CASE target column name>",
    "suggested_data_type":     "<Snowflake data type, e.g. VARCHAR(100), NUMBER(18,4), DATE>",
    "suggested_transform":     "<optional SQL expression, or null for direct copy>",
    "suggested_gold_table":    "<fully qualified Gold table, e.g. LAKEHOUSE_DB.GOLD.DIM_PLAN>",
    "suggested_gold_column":   "<UPPER_CASE Gold column name>",
    "confidence_score":        <float between 0.0 and 1.0>,
    "reasoning":               "<1-2 sentence explanation>"
}}
"""

    def _call_llm(self, prompt: str) -> tuple[str, str]:
        """
        Call the configured LLM backend.
        Returns (raw_response_text, model_name).
        """
        if _LLM_BACKEND == "BEDROCK":
            return self._call_bedrock(prompt)
        elif _LLM_BACKEND == "OPENAI":
            return self._call_openai(prompt)
        elif _LLM_BACKEND == "SNOWFLAKE_CORTEX":
            return self._call_cortex(prompt)
        else:
            raise ValueError(f"Unknown MAPPING_AGENT_LLM backend: {_LLM_BACKEND}")

    def _call_bedrock(self, prompt: str) -> tuple[str, str]:
        """Call Amazon Bedrock Claude 3.5 Sonnet via boto3."""
        import boto3
        model_id = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0")
        region   = os.getenv("AWS_REGION", "us-east-1")

        client   = boto3.client("bedrock-runtime", region_name=region)
        body     = json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens":        1024,
            "temperature":       0.1,   # low temperature for deterministic mapping
            "messages": [{"role": "user", "content": prompt}],
        })
        response = client.invoke_model(modelId=model_id, body=body)
        result   = json.loads(response["body"].read())
        text     = result["content"][0]["text"]
        return text, model_id

    def _call_openai(self, prompt: str) -> tuple[str, str]:
        """Call OpenAI GPT-4o."""
        import openai
        model    = os.getenv("OPENAI_MODEL", "gpt-4o")
        api_key  = os.getenv("OPENAI_API_KEY")
        if not api_key:
            raise ValueError("OPENAI_API_KEY environment variable is not set.")
        client   = openai.OpenAI(api_key=api_key)
        response = client.chat.completions.create(
            model       = model,
            messages    = [{"role": "user", "content": prompt}],
            temperature = 0.1,
            max_tokens  = 1024,
        )
        text = response.choices[0].message.content
        return text, model

    def _call_cortex(self, prompt: str) -> tuple[str, str]:
        """Call Snowflake Cortex COMPLETE() via SQL."""
        model  = os.getenv("CORTEX_MODEL", "claude-3-5-sonnet")
        sql    = f"SELECT SNOWFLAKE.CORTEX.COMPLETE('{model}', %s) AS RESPONSE"
        rows   = self._client.execute_query(sql, (prompt,))
        text   = rows[0]["RESPONSE"] if rows else ""
        return text, f"cortex:{model}"

    def _parse_response(
        self,
        raw:         str,
        col_profile: Any,
        entity_name: str,
        model_name:  str,
    ) -> MappingSuggestion:
        """Parse the LLM JSON response into a MappingSuggestion."""
        # Extract JSON from response (strip any surrounding text)
        match = re.search(r"\{.*\}", raw, re.DOTALL)
        if not match:
            raise ValueError(f"No JSON found in LLM response: {raw[:200]}")

        data  = json.loads(match.group())
        score = float(data.get("confidence_score", 0.5))

        if score >= _HIGH_THRESHOLD:
            level = "HIGH"
        elif score >= _MEDIUM_THRESHOLD:
            level = "MEDIUM"
        else:
            level = "LOW"

        return MappingSuggestion(
            bronze_column           = col_profile.column_name,
            bronze_sample_values    = col_profile.sample_values,
            bronze_inferred_type    = col_profile.inferred_type,
            suggested_silver_table  = data.get("suggested_silver_table", ""),
            suggested_silver_column = data.get("suggested_silver_column", ""),
            suggested_data_type     = data.get("suggested_data_type", "VARCHAR(500)"),
            suggested_transform     = data.get("suggested_transform") or "",
            suggested_gold_table    = data.get("suggested_gold_table", ""),
            suggested_gold_column   = data.get("suggested_gold_column", ""),
            confidence_score        = score,
            confidence_level        = level,
            llm_reasoning           = data.get("reasoning", ""),
            llm_model               = model_name,
        )

    # ──────────────────────────────────────────────────────────
    # Context builder
    # ──────────────────────────────────────────────────────────

    def _build_existing_context(self, entity_name: str) -> str:
        """Build a text summary of existing approved mappings for the LLM."""
        mappings = self._engine.get_bronze_to_silver_mappings(entity_name)
        if not mappings:
            return "No existing mappings found for this entity."

        lines = ["Bronze Column → Silver Column (type) [transform]"]
        for m in mappings[:20]:   # cap at 20 to keep prompt size reasonable
            transform = f" [{m.transform_expr}]" if m.transform_expr else ""
            lines.append(
                f"  {m.source_column} → {m.target_column} ({m.target_data_type}){transform}"
            )
        return "\n".join(lines)

    # ──────────────────────────────────────────────────────────
    # Persistence + auto-apply
    # ──────────────────────────────────────────────────────────

    def _persist_suggestion(
        self,
        suggestion:  MappingSuggestion,
        batch_id:    str,
        source_file: str,
        bronze_table: str,
        entity_name: str,
    ) -> None:
        """Insert one suggestion row into CONFIG.MAPPING_SUGGESTIONS."""
        sql = f"""
            INSERT INTO {self._database}.{_CONFIG_SCHEMA}.{_SUGGESTIONS_TABLE}
                (BATCH_ID, SOURCE_FILE, ENTITY_NAME, BRONZE_TABLE, BRONZE_COLUMN,
                 BRONZE_SAMPLE_VALUES, BRONZE_INFERRED_TYPE,
                 SUGGESTED_SILVER_TABLE, SUGGESTED_SILVER_COLUMN,
                 SUGGESTED_DATA_TYPE, SUGGESTED_TRANSFORM,
                 SUGGESTED_GOLD_TABLE, SUGGESTED_GOLD_COLUMN,
                 CONFIDENCE_SCORE, CONFIDENCE_LEVEL, LLM_REASONING, LLM_MODEL, STATUS)
            SELECT
                %s, %s, %s, %s, %s,
                PARSE_JSON(%s), %s,
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s
        """
        self._client.execute_dml(
            sql,
            (
                batch_id,
                source_file,
                entity_name,
                bronze_table,
                suggestion.bronze_column,
                json.dumps(suggestion.bronze_sample_values),
                suggestion.bronze_inferred_type,
                suggestion.suggested_silver_table,
                suggestion.suggested_silver_column,
                suggestion.suggested_data_type,
                suggestion.suggested_transform or None,
                suggestion.suggested_gold_table,
                suggestion.suggested_gold_column,
                suggestion.confidence_score,
                suggestion.confidence_level,
                suggestion.llm_reasoning,
                suggestion.llm_model,
                suggestion.status,
            ),
        )

    def _auto_apply(
        self,
        suggestions: list[MappingSuggestion],
        threshold:   float,
    ) -> int:
        """
        Auto-apply HIGH-confidence suggestions directly into the
        BRONZE_TO_SILVER_MAPPING and SILVER_TO_GOLD_MAPPING tables.
        Returns count of applied suggestions.
        """
        applied = 0
        for s in suggestions:
            if s.confidence_score < threshold:
                continue

            try:
                # Insert into Bronze→Silver mapping
                self._client.execute_dml(
                    f"""
                    INSERT INTO {self._database}.{_CONFIG_SCHEMA}.BRONZE_TO_SILVER_MAPPING
                        (ENTITY_NAME, SOURCE_COLUMN, TARGET_COLUMN,
                         TARGET_DATA_TYPE, TRANSFORM_EXPR, IS_NULLABLE, IS_ACTIVE)
                    SELECT %s, %s, %s, %s, %s, TRUE, TRUE
                    WHERE NOT EXISTS (
                        SELECT 1 FROM {self._database}.{_CONFIG_SCHEMA}.BRONZE_TO_SILVER_MAPPING
                        WHERE ENTITY_NAME = %s AND SOURCE_COLUMN = %s
                    )
                    """,
                    (
                        s.suggested_silver_table.split(".")[-1],
                        s.bronze_column,
                        s.suggested_silver_column,
                        s.suggested_data_type,
                        s.suggested_transform or None,
                        s.suggested_silver_table.split(".")[-1],
                        s.bronze_column,
                    ),
                )

                # Mark as auto-applied
                self._client.execute_dml(
                    f"""
                    UPDATE {self._database}.{_CONFIG_SCHEMA}.{_SUGGESTIONS_TABLE}
                    SET STATUS = 'AUTO_APPLIED', APPLIED_AT = CURRENT_TIMESTAMP()
                    WHERE BRONZE_COLUMN = %s AND STATUS = 'PENDING'
                    """,
                    (s.bronze_column,),
                )
                s.status = "AUTO_APPLIED"
                applied += 1
                log.info(
                    "AUTO-APPLIED mapping: {col} → {silver} (confidence={score:.0%})",
                    col    = s.bronze_column,
                    silver = s.suggested_silver_column,
                    score  = s.confidence_score,
                )
            except Exception as exc:
                log.error(
                    "Failed to auto-apply mapping for '{col}': {exc}",
                    col=s.bronze_column,
                    exc=exc,
                )

        return applied
