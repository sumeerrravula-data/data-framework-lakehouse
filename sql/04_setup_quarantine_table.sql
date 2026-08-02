-- ============================================================
-- 04_setup_quarantine_table.sql
-- Creates the generic Bronze quarantine table.
-- All quarantined records from any entity land here with
-- full context: source file, entity, failed rule, raw payload.
-- ============================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA BRONZE;

CREATE TABLE IF NOT EXISTS QUARANTINE (
    QUARANTINE_ID    NUMBER AUTOINCREMENT PRIMARY KEY,
    SOURCE_FILE      VARCHAR(1000) NOT NULL,         -- S3 path of the originating file
    ENTITY_NAME      VARCHAR(100),                   -- Detected entity (PLAN, ASSET, etc.)
    BRONZE_TABLE     VARCHAR(200),                   -- Bronze table the record was destined for
    RAW_RECORD       VARIANT       NOT NULL,         -- Full raw record as JSON
    FAILED_RULE_ID   NUMBER,                         -- FK to CONFIG.QUARANTINE_RULES
    FAILED_RULE_TYPE VARCHAR(50),                    -- Denormalised for fast querying
    ERROR_MESSAGE    VARCHAR(1000),                  -- Human-readable failure reason
    SEVERITY         VARCHAR(20)   DEFAULT 'ERROR',
    INGEST_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    BATCH_ID         VARCHAR(100),                   -- Unique run identifier for traceability
    IS_REPROCESSED   BOOLEAN       DEFAULT FALSE,    -- Flipped to TRUE after manual correction
    REPROCESSED_AT   TIMESTAMP_NTZ
);

COMMENT ON TABLE QUARANTINE IS
    'Holds records that failed quarantine rule checks during Bronze ingestion.';
