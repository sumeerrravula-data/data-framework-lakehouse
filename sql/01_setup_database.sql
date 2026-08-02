-- ============================================================
-- 01_setup_database.sql
-- Creates the LAKEHOUSE_DB database and all schemas.
-- Run once by a SYSADMIN or equivalent role.
-- ============================================================

USE ROLE SYSADMIN;

-- ────────────────────────────────────────────────────────────
-- Database
-- ────────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS LAKEHOUSE_DB
    COMMENT = 'Medallion Lakehouse: Bronze / Silver / Gold / Config';

-- ────────────────────────────────────────────────────────────
-- Schemas
-- ────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS LAKEHOUSE_DB.BRONZE
    COMMENT = 'Raw ingestion layer — append-only, unvalidated';

CREATE SCHEMA IF NOT EXISTS LAKEHOUSE_DB.SILVER
    COMMENT = 'Curated / cleansed entity tables';

CREATE SCHEMA IF NOT EXISTS LAKEHOUSE_DB.GOLD
    COMMENT = 'Aggregated star-schema tables for BI and reporting';

CREATE SCHEMA IF NOT EXISTS LAKEHOUSE_DB.CONFIG
    COMMENT = 'Framework config: mapping tables, entity registry, quarantine rules';
