-- To run as ACCOUNTADMIN
CREATE WAREHOUSE IF NOT EXISTS ecommerce_wh
    WAREHOUSE_SIZE = 'XSMALL' --smallest = cheapest;
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPEND = TRUE; 

CREATE DATABASE IF NOT EXISTS ecommerce; 

--Three schemas mirroring the ELT layers
CREATE SCHEMA IF NOT EXISTS ecommerce.raw;  --Kafka consumer lands here
CREATE SCHEMA IF NOT EXISTS ecommerce.staging; -- dbt staging models
CREATE SCHEMA IF NOT EXISTS ecommerce.analytics; --dbt marts (fact/dim tables       

--File format used by the CSV loader script (load_raw_script.py)
USE DATABASE ecommerce; 
USE SCHEMA raw; 

CREATE FILE FORMAT IF NOT EXISTS csv_format
    TYPE = 'CSV'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1
    NULL_IF = ('NULL', 'null', '')
    EMPTY_FIELD_AS_NULL = TRUE; 

CREATE TABLE IF NOT EXISTS streamed_order_events (
    event_type VARCHAR, 
    order_id VARCHAR,
    emitted_at TIMESTAMP_NTZ, 
    payload VARIANT,       -- Snowflake's native semi-structured type
    loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
); 


