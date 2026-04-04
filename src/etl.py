# ============================================================================
# ETL PIPELINE - DATA INGESTION & TRANSFORMATION
# ============================================================================
# Purpose: Load sales data from multiple sources, clean, and prepare for analysis
# Author: Data Team
# Last Updated: 2026-04-04

import os
from pyspark.sql.functions import col
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    max as spark_max,
    datediff,
    current_date,
    from_unixtime,
    to_timestamp,
    when,
    dayofweek, hour, month
)

# ============================================================================
# 1. DATA INGESTION (EXTRACT)
# ============================================================================
# Load data from multiple sources (CSV, Parquet, Database)
# Create Spark Session

spark = SparkSession.builder \
    .appName("ETL-Brazilian-Ecommerce") \
    .getOrCreate()

# Read all 9 CSV files
orders = spark.read.csv('../data/raw/olist_orders_dataset.csv', header=True, inferSchema=True)
order_items = spark.read.csv('../data/raw/olist_order_items_dataset.csv', header=True, inferSchema=True)
customers = spark.read.csv('../data/raw/olist_customers_dataset.csv', header=True, inferSchema=True)
products = spark.read.csv('../data/raw/olist_products_dataset.csv', header=True, inferSchema=True)
payments = spark.read.csv('../data/raw/olist_order_payments_dataset.csv', header=True, inferSchema=True)
reviews = spark.read.csv('../data/raw/olist_order_reviews_dataset.csv', header=True, inferSchema=True)
sellers = spark.read.csv('../data/raw/olist_sellers_dataset.csv', header=True, inferSchema=True)
geolocation = spark.read.csv('../data/raw/olist_geolocation_dataset.csv', header=True, inferSchema=True)
products_translation = spark.read.csv('../data/raw/product_category_name_translation.csv', header=True, inferSchema=True)

# Create temporary views
orders.createOrReplaceTempView("orders")
order_items.createOrReplaceTempView("order_items")
customers.createOrReplaceTempView("customers")
products.createOrReplaceTempView("products")
payments.createOrReplaceTempView("payments")
reviews.createOrReplaceTempView("reviews")
sellers.createOrReplaceTempView("sellers")

# ============================================================================
# 2. Remove Outliers IQR
# ============================================================================
# Remove nulls, duplicates, and fix data quality issues

def remove_outliers_iqr(df, cols, multiplier=1.5, relative_error=0.01):
    filtered_df = df

    for c in cols:
        q1, q3 = filtered_df.approxQuantile(c, [0.25, 0.75], relative_error)
        iqr = q3 - q1
        lower_bound = q1 - multiplier * iqr
        upper_bound = q3 + multiplier * iqr

        print(f"[{c}] Q1={q1}, Q3={q3}, IQR={iqr}")
        print(f"[{c}] lower={lower_bound}, upper={upper_bound}")

        filtered_df = filtered_df.filter(
            (col(c) >= lower_bound) & (col(c) <= upper_bound)
        )

    return filtered_df


order_items = remove_outliers_iqr(order_items, ["price", "freight_value"])
payments = remove_outliers_iqr(payments, ["payment_value"])

# ============================================================================
# 3. JOIN ALL TABLES 
# ============================================================================

combined = spark.sql("""
    SELECT 
        o.order_id,
        o.customer_id,
        o.order_status,
        o.order_purchase_timestamp,
        o.order_approved_at,
        o.order_delivered_carrier_date,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        oi.order_item_id,
        oi.product_id,
        oi.seller_id,
        oi.shipping_limit_date,
        oi.price,
        oi.freight_value,
        c.customer_unique_id,
        c.customer_zip_code_prefix,
        c.customer_city,
        c.customer_state,
        p.product_category_name,
        p.product_name_lenght,
        p.product_description_lenght,
        p.product_photos_qty,
        p.product_weight_g,
        p.product_length_cm,
        p.product_height_cm,
        p.product_width_cm,
        py.payment_sequential,
        py.payment_type,
        py.payment_installments,
        py.payment_value,
        r.review_id,
        r.review_score,
        r.review_comment_title,
        r.review_comment_message,
        r.review_creation_date,
        s.seller_zip_code_prefix,
        s.seller_city,
        s.seller_state
    FROM orders o
    LEFT JOIN order_items oi ON o.order_id = oi.order_id
    LEFT JOIN customers c ON o.customer_id = c.customer_id
    LEFT JOIN products p ON oi.product_id = p.product_id
    LEFT JOIN payments py ON o.order_id = py.order_id
    LEFT JOIN reviews r ON o.order_id = r.order_id
    LEFT JOIN sellers s ON oi.seller_id = s.seller_id
""")

# ============================================================================
# 4. DATA CLEANING 
# ============================================================================
# Remove nulls, duplicates, and fix data quality issues

# Data Cleaning
def data_cleaning(df):

    df = df.dropDuplicates()
    df = df.dropna(subset=["customer_id", "order_id"])
    df = df.dropna(subset=["price", "freight_value"])


    # filter negative values
    df = df.filter(col("price") >= 0)
    df = df.filter(col("freight_value") >= 0)
    df = df.filter(col("payment_value") >= 0)

    return df

combined = data_cleaning(combined)

# Data Validation
print("Total records:", combined.count())
print("Total columns:", len(combined.columns))
print("\nNull values per column:")

combined.select([count(when(col(c).isNull(), c)).alias(c) for c in combined.columns]).show(truncate=False)



# 5. order_purchase_timestamp nanosaniye -> timestamp
# Senin veri 19 haneli olduğu için nanosaniye
# önce 1_000_000_000'a bölüp saniyeye çeviriyoruz
# sonra gerçek timestamp tipine dönüştürüyoruz
# --------------------------------------------------

# ============================================================================
# 5. SAVE PROCESSED DATA
# ============================================================================

def timestamp_converter(df):
    df = df.withColumn(
        "order_purchase_timestamp",
        to_timestamp(
            from_unixtime(col("order_purchase_timestamp") / 1_000_000_000)
        )
    )
    return df

combined = timestamp_converter(combined)


# ============================================================================
# 5. SAVE PROCESSED DATA
# ============================================================================
# Save processed data — use pandas/pyarrow to avoid winutils requirement on Windows

os.makedirs("../data/processed", exist_ok=True)
combined.toPandas().to_parquet(
    "../data/processed/combined_data.parquet",
    engine="pyarrow",
    index=False
)
print("Data saved to data/processed/combined_data.parquet")


# Stop Spark Session
spark.stop()

