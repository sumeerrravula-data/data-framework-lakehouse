-- ============================================================
-- 02_setup_stage.sql
-- Creates an external S3 stage used by COPY INTO to load files
-- from S3 into Bronze tables.
-- Run after populating .env values for your S3 bucket/prefix.
-- ============================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA BRONZE;

-- ────────────────────────────────────────────────────────────
-- Storage Integration (run once per AWS account — ACCOUNTADMIN)
-- Replace <YOUR_S3_BUCKET> with your actual bucket name.
-- ────────────────────────────────────────────────────────────
USE ROLE ACCOUNTADMIN;

CREATE STORAGE INTEGRATION IF NOT EXISTS S3_LAKEHOUSE_INTEGRATION
    TYPE                      = EXTERNAL_STAGE
    STORAGE_PROVIDER          = 'S3'
    ENABLED                   = TRUE
    STORAGE_AWS_ROLE_ARN      = 'arn:aws:iam::<YOUR_ACCOUNT_ID>:role/<YOUR_SNOWFLAKE_ROLE>'
    STORAGE_ALLOWED_LOCATIONS = ('s3://<YOUR_S3_BUCKET>/');

-- After creation, run the following to retrieve the AWS IAM values
-- needed to complete the trust relationship in your AWS IAM role:
-- DESC INTEGRATION S3_LAKEHOUSE_INTEGRATION;

-- ────────────────────────────────────────────────────────────
-- External Stage
-- ────────────────────────────────────────────────────────────
USE ROLE SYSADMIN;
USE DATABASE LAKEHOUSE_DB;
USE SCHEMA BRONZE;

CREATE STAGE IF NOT EXISTS S3_STAGE
    STORAGE_INTEGRATION = S3_LAKEHOUSE_INTEGRATION
    URL                 = 's3://<YOUR_S3_BUCKET>/incoming/'
    FILE_FORMAT         = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
    COMMENT             = 'External stage pointing to the S3 incoming prefix';

-- Verify the stage is reachable
-- LIST @LAKEHOUSE_DB.BRONZE.S3_STAGE;
