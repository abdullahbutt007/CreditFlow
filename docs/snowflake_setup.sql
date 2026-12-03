-- =============================================================================
-- CreditFlow - one-off Snowflake setup (run in Snowsight as ACCOUNTADMIN)
-- Recorded here so the warehouse can be rebuilt from scratch. No secrets.
-- =============================================================================
USE ROLE ACCOUNTADMIN;

-- Compute: smallest warehouse, suspends after 60s idle (pay only while working)
CREATE WAREHOUSE IF NOT EXISTS CREDITFLOW_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;

-- Cost guardrail
CREATE RESOURCE MONITOR IF NOT EXISTS CREDITFLOW_MONITOR
  WITH CREDIT_QUOTA = 20 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE CREDITFLOW_WH SET RESOURCE_MONITOR = CREDITFLOW_MONITOR;

-- Storage
CREATE DATABASE IF NOT EXISTS CREDITFLOW;
CREATE SCHEMA IF NOT EXISTS CREDITFLOW.RAW;

-- Least-privilege role for the pipeline
CREATE ROLE IF NOT EXISTS CREDITFLOW_TRANSFORMER;
GRANT USAGE ON WAREHOUSE CREDITFLOW_WH TO ROLE CREDITFLOW_TRANSFORMER;
GRANT USAGE, CREATE SCHEMA ON DATABASE CREDITFLOW TO ROLE CREDITFLOW_TRANSFORMER;
GRANT ALL ON SCHEMA CREDITFLOW.RAW TO ROLE CREDITFLOW_TRANSFORMER;
GRANT ROLE CREDITFLOW_TRANSFORMER TO ROLE SYSADMIN;

-- Service user for dbt/Airflow: key-pair auth only, no password
CREATE USER IF NOT EXISTS CREDITFLOW_DBT
  TYPE = SERVICE DEFAULT_ROLE = CREDITFLOW_TRANSFORMER DEFAULT_WAREHOUSE = CREDITFLOW_WH;
GRANT ROLE CREDITFLOW_TRANSFORMER TO USER CREDITFLOW_DBT;
-- ALTER USER CREDITFLOW_DBT SET RSA_PUBLIC_KEY = '<public key from ~/.snowflake/creditflow_dbt_key.pub>';

-- S3 access - preferred: storage integration (IAM role + external ID, no keys in Snowflake)
CREATE STORAGE INTEGRATION IF NOT EXISTS S3_CREDITFLOW
  TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<aws_account_id>:role/creditflow-snowflake-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://creditflow-raw-abdullah/processed/');
GRANT USAGE ON INTEGRATION S3_CREDITFLOW TO ROLE CREDITFLOW_TRANSFORMER;
-- DESC INTEGRATION S3_CREDITFLOW;  -> put STORAGE_AWS_IAM_USER_ARN + EXTERNAL_ID in the role's trust policy
-- NOTE: the AWS free/project account blocked cross-account sts:AssumeRole, so the
-- stage below currently uses scoped IAM-user credentials as an interim workaround.

USE ROLE CREDITFLOW_TRANSFORMER;
USE WAREHOUSE CREDITFLOW_WH;
USE SCHEMA CREDITFLOW.RAW;

CREATE FILE FORMAT IF NOT EXISTS PARQUET_FORMAT TYPE = PARQUET USE_LOGICAL_TYPE = TRUE;

-- Preferred (once cross-account roles are allowed):
--   CREATE OR REPLACE STAGE S3_PROCESSED_STAGE STORAGE_INTEGRATION = S3_CREDITFLOW
--     URL = 's3://creditflow-raw-abdullah/processed/' FILE_FORMAT = PARQUET_FORMAT;
-- Interim (credentials typed in Snowsight only - never committed):
--   CREATE OR REPLACE STAGE S3_PROCESSED_STAGE URL = 's3://creditflow-raw-abdullah/processed/'
--     CREDENTIALS = (AWS_KEY_ID = '...' AWS_SECRET_KEY = '...') FILE_FORMAT = PARQUET_FORMAT;

-- RAW landing tables (+ source file and load time for lineage)
CREATE TABLE IF NOT EXISTS CUSTOMERS (
  customer_id STRING, first_name STRING, last_name STRING, email STRING,
  date_of_birth STRING, postcode STRING, city STRING, employment_status STRING,
  annual_income NUMBER, signup_date STRING, email_valid BOOLEAN,
  filename STRING, loaded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS ACCOUNTS (
  account_id STRING, customer_id STRING, product STRING, credit_limit NUMBER,
  apr FLOAT, opened_date STRING, status STRING, opening_balance NUMBER(12,2),
  filename STRING, loaded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS TRANSACTIONS (
  transaction_id STRING, account_id STRING, transaction_ts TIMESTAMP_NTZ,
  merchant_name STRING, merchant_category STRING, amount NUMBER(12,2),
  currency STRING, status STRING, arrival_date DATE,
  filename STRING, loaded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS REPAYMENTS (
  repayment_id STRING, account_id STRING, payment_date TIMESTAMP_NTZ,
  amount NUMBER(12,2), payment_method STRING, arrival_date DATE,
  filename STRING, loaded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());

-- Daily loading is done by ingestion/load_to_snowflake.py, run by Airflow:
-- per day it DELETEs that day's rows and re-COPYs the day's file (partition overwrite).

-- Stage 6 migration (switching transactions/repayments to daily deltas), run once:
--   USE ROLE CREDITFLOW_TRANSFORMER; USE SCHEMA CREDITFLOW.RAW;
--   TRUNCATE TABLE CUSTOMERS; TRUNCATE TABLE ACCOUNTS;
--   TRUNCATE TABLE TRANSACTIONS; TRUNCATE TABLE REPAYMENTS;
--   ALTER TABLE TRANSACTIONS ADD COLUMN arrival_date DATE;
--   ALTER TABLE REPAYMENTS ADD COLUMN arrival_date DATE;
--   ALTER TABLE ACCOUNTS ADD COLUMN opening_balance NUMBER(12,2);   -- balance brought forward
