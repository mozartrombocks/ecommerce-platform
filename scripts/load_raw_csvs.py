import snowflake.connector
import os
from pathlib import Path

conn = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    password=os.environ["SNOWFLAKE_PASSWORD"],
    warehouse="ecommerce_wh",
    database="ecommerce",
    schema="raw"
)

cursor = conn.cursor()
cursor.execute("CREATE STAGE IF NOT EXISTS raw_stage")

# Explicit CREATE TABLE statements — no INFER_SCHEMA, no casing ambiguity
table_ddls = {
    "orders": """
        CREATE TABLE IF NOT EXISTS orders (
            ORDER_ID                        VARCHAR,
            CUSTOMER_ID                     VARCHAR,
            ORDER_STATUS                    VARCHAR,
            ORDER_PURCHASE_TIMESTAMP        TIMESTAMP_NTZ,
            ORDER_APPROVED_AT               TIMESTAMP_NTZ,
            ORDER_DELIVERED_CARRIER_DATE    TIMESTAMP_NTZ,
            ORDER_DELIVERED_CUSTOMER_DATE   TIMESTAMP_NTZ,
            ORDER_ESTIMATED_DELIVERY_DATE   TIMESTAMP_NTZ
        )
    """,
    "customers": """
        CREATE TABLE IF NOT EXISTS customers (
            CUSTOMER_ID                 VARCHAR,
            CUSTOMER_UNIQUE_ID          VARCHAR,
            CUSTOMER_ZIP_CODE_PREFIX    VARCHAR,
            CUSTOMER_CITY               VARCHAR,
            CUSTOMER_STATE              VARCHAR
        )
    """,
    "order_items": """
        CREATE TABLE IF NOT EXISTS order_items (
            ORDER_ID            VARCHAR,
            ORDER_ITEM_ID       INTEGER,
            PRODUCT_ID          VARCHAR,
            SELLER_ID           VARCHAR,
            SHIPPING_LIMIT_DATE TIMESTAMP_NTZ,
            PRICE               FLOAT,
            FREIGHT_VALUE       FLOAT
        )
    """,
    "order_payments": """
        CREATE TABLE IF NOT EXISTS order_payments (
            ORDER_ID                VARCHAR,
            PAYMENT_SEQUENTIAL      INTEGER,
            PAYMENT_TYPE            VARCHAR,
            PAYMENT_INSTALLMENTS    INTEGER,
            PAYMENT_VALUE           FLOAT
        )
    """,
    "order_reviews": """
        CREATE TABLE IF NOT EXISTS order_reviews (
            REVIEW_ID               VARCHAR,
            ORDER_ID                VARCHAR,
            REVIEW_SCORE            INTEGER,
            REVIEW_COMMENT_TITLE    VARCHAR,
            REVIEW_COMMENT_MESSAGE  VARCHAR,
            REVIEW_CREATION_DATE    TIMESTAMP_NTZ,
            REVIEW_ANSWER_TIMESTAMP TIMESTAMP_NTZ
        )
    """,
    "sellers": """
        CREATE TABLE IF NOT EXISTS sellers (
            SELLER_ID               VARCHAR,
            SELLER_ZIP_CODE_PREFIX  VARCHAR,
            SELLER_CITY             VARCHAR,
            SELLER_STATE            VARCHAR
        )
    """
}

csv_tables = {
    "orders":         "olist_orders_dataset.csv",
    "customers":      "olist_customers_dataset.csv",
    "order_items":    "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews":  "olist_order_reviews_dataset.csv",
    "sellers":        "olist_sellers_dataset.csv",
}

data_dir = Path(__file__).resolve().parent.parent / "data" / "olist"

for table, filename in csv_tables.items():
    filepath = data_dir / filename
    print(f"Loading {filename} → raw.{table}...")

    cursor.execute(table_ddls[table])

    # Truncate first so re-runs don't duplicate data
    cursor.execute(f"TRUNCATE TABLE IF EXISTS {table}")

    cursor.execute(
        f"PUT file://{filepath} @raw_stage AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
    )

    cursor.execute(f"""
        COPY INTO {table}
        FROM @raw_stage/{filename}.gz
        FILE_FORMAT = (
            TYPE = 'CSV'
            FIELD_OPTIONALLY_ENCLOSED_BY = '"'
            SKIP_HEADER = 1
            NULL_IF = ('NULL', 'null', '')
            EMPTY_FIELD_AS_NULL = TRUE
        )
        PURGE = TRUE
        ON_ERROR = 'CONTINUE'
    """)

    print(f"  ✓ {table} loaded")

cursor.close()
conn.close()
print("\nAll tables loaded into ecommerce.raw")

