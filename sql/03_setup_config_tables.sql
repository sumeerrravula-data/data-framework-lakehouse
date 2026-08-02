-- ============================================================
-- 03_setup_config_tables.sql
-- Creates all CONFIG schema tables that drive the framework:
--   • ENTITY_REGISTRY          — maps entity names to Silver tables
--   • BRONZE_TO_SILVER_MAPPING — column-level transform rules
--   • SILVER_TO_GOLD_MAPPING   — aggregation/mapping rules
--   • QUARANTINE_RULES         — configurable data quality rules
-- ============================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA CONFIG;

-- ────────────────────────────────────────────────────────────
-- ENTITY_REGISTRY
-- Maps a detected entity name (from file headers) to its
-- corresponding Silver table and a set of identifying keywords.
-- ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS ENTITY_REGISTRY (
    ENTITY_ID          NUMBER AUTOINCREMENT PRIMARY KEY,
    ENTITY_NAME        VARCHAR(100)  NOT NULL UNIQUE,   -- e.g. PLAN, PLAN_SPONSOR, ASSET
    SILVER_TABLE_NAME  VARCHAR(200)  NOT NULL,          -- e.g. LAKEHOUSE_DB.SILVER.PLAN
    DETECTION_KEYWORDS VARCHAR(2000) NOT NULL,          -- comma-separated column name hints
    IS_ACTIVE          BOOLEAN       DEFAULT TRUE,
    CREATED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COMMENT ON TABLE ENTITY_REGISTRY IS
    'Registry of known business entities and their Silver layer target tables.';

-- Seed: example entities
INSERT INTO ENTITY_REGISTRY (ENTITY_NAME, SILVER_TABLE_NAME, DETECTION_KEYWORDS)
SELECT * FROM VALUES
    ('PLAN',         'LAKEHOUSE_DB.SILVER.PLAN',         'plan_id,plan_name,plan_type,effective_date'),
    ('PLAN_SPONSOR', 'LAKEHOUSE_DB.SILVER.PLAN_SPONSOR', 'sponsor_id,sponsor_name,ein,sponsor_type'),
    ('ASSET',        'LAKEHOUSE_DB.SILVER.ASSET',        'asset_id,asset_name,asset_class,cusip,isin,ticker')
WHERE NOT EXISTS (SELECT 1 FROM ENTITY_REGISTRY LIMIT 1);


-- ────────────────────────────────────────────────────────────
-- BRONZE_TO_SILVER_MAPPING
-- Defines how each raw (Bronze) column maps to a Silver column,
-- including optional transformation expressions.
-- ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS BRONZE_TO_SILVER_MAPPING (
    MAPPING_ID          NUMBER AUTOINCREMENT PRIMARY KEY,
    ENTITY_NAME         VARCHAR(100)  NOT NULL,          -- FK to ENTITY_REGISTRY
    SOURCE_COLUMN       VARCHAR(200)  NOT NULL,          -- Column name in Bronze raw table
    TARGET_COLUMN       VARCHAR(200)  NOT NULL,          -- Column name in Silver table
    TARGET_DATA_TYPE    VARCHAR(50)   NOT NULL,          -- Snowflake data type e.g. VARCHAR, NUMBER, DATE
    TRANSFORM_EXPR      VARCHAR(2000),                   -- Optional SQL expression, NULL = direct copy
    IS_NULLABLE         BOOLEAN       DEFAULT TRUE,
    IS_ACTIVE           BOOLEAN       DEFAULT TRUE,
    CREATED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COMMENT ON TABLE BRONZE_TO_SILVER_MAPPING IS
    'Column-level mapping from Bronze raw tables to Silver curated tables, with optional SQL transforms.';

-- Seed: example Plan mappings
INSERT INTO BRONZE_TO_SILVER_MAPPING (ENTITY_NAME, SOURCE_COLUMN, TARGET_COLUMN, TARGET_DATA_TYPE, TRANSFORM_EXPR, IS_NULLABLE)
SELECT * FROM VALUES
    ('PLAN', 'plan_id',       'PLAN_ID',       'VARCHAR(50)',  NULL,                              FALSE),
    ('PLAN', 'plan_name',     'PLAN_NAME',      'VARCHAR(255)', 'UPPER(TRIM(plan_name))',          FALSE),
    ('PLAN', 'plan_type',     'PLAN_TYPE',      'VARCHAR(100)', 'UPPER(TRIM(plan_type))',          TRUE),
    ('PLAN', 'effective_date','EFFECTIVE_DATE', 'DATE',         'TRY_TO_DATE(effective_date)',     TRUE),
    ('PLAN', 'status',        'STATUS',         'VARCHAR(20)',  'UPPER(COALESCE(status,''UNKNOWN''))', TRUE)
WHERE NOT EXISTS (SELECT 1 FROM BRONZE_TO_SILVER_MAPPING WHERE ENTITY_NAME = 'PLAN' LIMIT 1);

-- Seed: example Plan Sponsor mappings
INSERT INTO BRONZE_TO_SILVER_MAPPING (ENTITY_NAME, SOURCE_COLUMN, TARGET_COLUMN, TARGET_DATA_TYPE, TRANSFORM_EXPR, IS_NULLABLE)
SELECT * FROM VALUES
    ('PLAN_SPONSOR', 'sponsor_id',   'SPONSOR_ID',   'VARCHAR(50)',  NULL,                          FALSE),
    ('PLAN_SPONSOR', 'sponsor_name', 'SPONSOR_NAME', 'VARCHAR(255)', 'UPPER(TRIM(sponsor_name))',   FALSE),
    ('PLAN_SPONSOR', 'ein',          'EIN',           'VARCHAR(20)',  'REGEXP_REPLACE(ein,''[^0-9]'','''')', TRUE),
    ('PLAN_SPONSOR', 'sponsor_type', 'SPONSOR_TYPE', 'VARCHAR(100)', 'UPPER(TRIM(sponsor_type))',   TRUE)
WHERE NOT EXISTS (SELECT 1 FROM BRONZE_TO_SILVER_MAPPING WHERE ENTITY_NAME = 'PLAN_SPONSOR' LIMIT 1);

-- Seed: example Asset mappings
INSERT INTO BRONZE_TO_SILVER_MAPPING (ENTITY_NAME, SOURCE_COLUMN, TARGET_COLUMN, TARGET_DATA_TYPE, TRANSFORM_EXPR, IS_NULLABLE)
SELECT * FROM VALUES
    ('ASSET', 'asset_id',    'ASSET_ID',    'VARCHAR(50)',  NULL,                        FALSE),
    ('ASSET', 'asset_name',  'ASSET_NAME',  'VARCHAR(255)', 'UPPER(TRIM(asset_name))',   FALSE),
    ('ASSET', 'asset_class', 'ASSET_CLASS', 'VARCHAR(100)', 'UPPER(TRIM(asset_class))',  TRUE),
    ('ASSET', 'cusip',       'CUSIP',        'VARCHAR(9)',   'UPPER(TRIM(cusip))',        TRUE),
    ('ASSET', 'isin',        'ISIN',         'VARCHAR(12)',  'UPPER(TRIM(isin))',         TRUE),
    ('ASSET', 'ticker',      'TICKER',       'VARCHAR(20)',  'UPPER(TRIM(ticker))',       TRUE)
WHERE NOT EXISTS (SELECT 1 FROM BRONZE_TO_SILVER_MAPPING WHERE ENTITY_NAME = 'ASSET' LIMIT 1);


-- ────────────────────────────────────────────────────────────
-- SILVER_TO_GOLD_MAPPING
-- Defines how Silver columns roll up or map into Gold layer
-- fact and dimension tables.
-- ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS SILVER_TO_GOLD_MAPPING (
    MAPPING_ID        NUMBER AUTOINCREMENT PRIMARY KEY,
    SILVER_ENTITY     VARCHAR(100)  NOT NULL,            -- Source entity in Silver
    SILVER_COLUMN     VARCHAR(200)  NOT NULL,            -- Silver column name
    GOLD_TABLE        VARCHAR(200)  NOT NULL,            -- Target Gold table
    GOLD_COLUMN       VARCHAR(200)  NOT NULL,            -- Target Gold column
    AGGREGATION_RULE  VARCHAR(500),                      -- e.g. SUM, COUNT, NONE (direct)
    IS_ACTIVE         BOOLEAN       DEFAULT TRUE,
    CREATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COMMENT ON TABLE SILVER_TO_GOLD_MAPPING IS
    'Column-level mapping from Silver curated tables to Gold aggregated/dimensional tables.';

-- Seed: example Gold mappings (Plan → Dim + Fact)
INSERT INTO SILVER_TO_GOLD_MAPPING (SILVER_ENTITY, SILVER_COLUMN, GOLD_TABLE, GOLD_COLUMN, AGGREGATION_RULE)
SELECT * FROM VALUES
    ('PLAN', 'PLAN_ID',       'LAKEHOUSE_DB.GOLD.DIM_PLAN', 'PLAN_ID',       'NONE'),
    ('PLAN', 'PLAN_NAME',     'LAKEHOUSE_DB.GOLD.DIM_PLAN', 'PLAN_NAME',     'NONE'),
    ('PLAN', 'PLAN_TYPE',     'LAKEHOUSE_DB.GOLD.DIM_PLAN', 'PLAN_TYPE',     'NONE'),
    ('PLAN', 'EFFECTIVE_DATE','LAKEHOUSE_DB.GOLD.DIM_PLAN', 'EFFECTIVE_DATE','NONE'),
    ('PLAN', 'STATUS',        'LAKEHOUSE_DB.GOLD.DIM_PLAN', 'STATUS',        'NONE')
WHERE NOT EXISTS (SELECT 1 FROM SILVER_TO_GOLD_MAPPING WHERE SILVER_ENTITY = 'PLAN' LIMIT 1);


-- ────────────────────────────────────────────────────────────
-- QUARANTINE_RULES
-- Configurable data quality rules applied during Bronze load.
-- Bad records are routed to the quarantine side-table.
-- ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS QUARANTINE_RULES (
    RULE_ID          NUMBER AUTOINCREMENT PRIMARY KEY,
    ENTITY_NAME      VARCHAR(100)  NOT NULL,             -- Entity this rule applies to (* = all)
    COLUMN_NAME      VARCHAR(200)  NOT NULL,             -- Column to check (* = row-level)
    RULE_TYPE        VARCHAR(50)   NOT NULL,             -- null_check | range | regex | referential | custom
    RULE_EXPRESSION  VARCHAR(2000) NOT NULL,             -- The actual rule expression or pattern
    SEVERITY         VARCHAR(20)   DEFAULT 'ERROR',      -- ERROR | WARNING
    ACTION           VARCHAR(20)   DEFAULT 'QUARANTINE', -- QUARANTINE | WARN | REJECT
    ERROR_MESSAGE    VARCHAR(500),                       -- Human-readable description
    IS_ACTIVE        BOOLEAN       DEFAULT TRUE,
    CREATED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COMMENT ON TABLE QUARANTINE_RULES IS
    'Configurable data quality rules. Violations route records to the Bronze quarantine table.';

-- Seed: example quarantine rules
INSERT INTO QUARANTINE_RULES (ENTITY_NAME, COLUMN_NAME, RULE_TYPE, RULE_EXPRESSION, SEVERITY, ACTION, ERROR_MESSAGE)
SELECT * FROM VALUES
    -- Null checks
    ('PLAN',         'plan_id',       'null_check',  'plan_id IS NOT NULL',                              'ERROR',   'QUARANTINE', 'Plan ID must not be null'),
    ('PLAN',         'plan_name',     'null_check',  'plan_name IS NOT NULL',                            'ERROR',   'QUARANTINE', 'Plan Name must not be null'),
    ('PLAN_SPONSOR', 'sponsor_id',    'null_check',  'sponsor_id IS NOT NULL',                           'ERROR',   'QUARANTINE', 'Sponsor ID must not be null'),
    ('ASSET',        'asset_id',      'null_check',  'asset_id IS NOT NULL',                             'ERROR',   'QUARANTINE', 'Asset ID must not be null'),
    -- Regex checks
    ('PLAN_SPONSOR', 'ein',           'regex',       'REGEXP_LIKE(ein, ''^[0-9]{2}-[0-9]{7}$'')',        'WARNING', 'WARN',       'EIN should match format 00-0000000'),
    ('ASSET',        'cusip',         'regex',       'REGEXP_LIKE(cusip, ''^[A-Z0-9]{9}$'')',            'WARNING', 'WARN',       'CUSIP must be 9 alphanumeric characters'),
    ('ASSET',        'isin',          'regex',       'REGEXP_LIKE(isin, ''^[A-Z]{2}[A-Z0-9]{9}[0-9]$'')', 'WARNING', 'WARN',     'ISIN must be 12 characters in standard format'),
    -- Custom / range checks
    ('*',            '*',             'custom',      'LENGTH(TRIM(COALESCE(plan_id, sponsor_id, asset_id, ''''))) > 0', 'ERROR', 'QUARANTINE', 'Primary key field must not be empty string')
WHERE NOT EXISTS (SELECT 1 FROM QUARANTINE_RULES LIMIT 1);
