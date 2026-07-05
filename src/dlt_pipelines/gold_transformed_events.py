# ════════════════════════════════════════════════════════════════════════════
# GOLD LAYER — Dimensional Model (Star Schema)
# dim/fact tables for ad-hoc SQL, joins, and downstream modeling
# ════════════════════════════════════════════════════════════════════════════
import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.table(name="dim_user", comment="Unique user lookup table")
def dim_user():
    return dlt.read("silver.events_cleaned").select("user_id").distinct()

@dlt.table(name="dim_product", comment="Product master data with hierarchy")
def dim_product():
    return (
        dlt.read("silver.events_cleaned")
            .filter(col("product_id").isNotNull())
            # Group by the ID to ensure uniqueness
            .groupBy("product_id")
            .agg(
                first("category_id").alias("category_id"),
                first("category_code").alias("category_code"),
                first("brand").alias("brand")
            )
            .withColumn("category_l1", split(col("category_code"), "\\.").getItem(0))
            .withColumn("category_l2", split(col("category_code"), "\\.").getItem(1))
            .withColumn("category_l3", split(col("category_code"), "\\.").getItem(2))
    )

@dlt.table(name="dim_date", comment="Time dimension for optimized filtering")
def dim_date():
    return (
        dlt.read("silver.events_cleaned")
            .select(col("event_time").cast("date").alias("date_key"))
            .distinct()
            .withColumn("year", year(col("date_key")))
            .withColumn("month", month(col("date_key")))
            .withColumn("day", dayofmonth(col("date_key")))
            .withColumn("day_of_week", dayofweek(col("date_key")))
            .withColumn("is_weekend", when(col("day_of_week").isin([1, 7]), True).otherwise(False))
    )

@dlt.table(name="fact_events", comment="Streaming fact table for all e-commerce actions")
def fact_events():
    return (
        dlt.read_stream("silver.events_cleaned")
            .select(
                "event_time", 
                col("event_time").cast("date").alias("event_date"),
                "event_type", "product_id", "user_id", "user_session", "price"
            )
    )

# --- AGG_DAILY_KPIS ---
@dlt.table(name="agg_daily_kpis")
def agg_daily_kpis():
    return (
        dlt.read("fact_events")
            .groupBy("event_date")
            .agg(
                sum(when(col("event_type") == "purchase", col("price"))).alias("revenue"),
                count(when(col("event_type") == "purchase", 1)).alias("orders"),
                count_distinct("user_id").alias("daily_active_users"),
                (sum(when(col("event_type") == "purchase", col("price"))) / 
                 count(when(col("event_type") == "purchase", 1))).alias("average_order_value")
            )
    )

# --- AGG_PRODUCT_PERFORMANCE ---
@dlt.table(name="agg_product_performance")
def agg_product_performance():
    return (
        dlt.read("fact_events")
            .groupBy("product_id")
            .agg(
                count(when(col("event_type") == "view", 1)).alias("total_views"),
                count(when(col("event_type") == "cart", 1)).alias("total_cart_adds"),
                count(when(col("event_type") == "purchase", 1)).alias("total_sales")
            )
    )

# --- AGG_CUSTOMER_METRICS ---
@dlt.table(name="agg_customer_metrics")
def agg_customer_metrics():
    return (
        dlt.read("fact_events")
            .groupBy("user_id")
            .agg(
                count(when(col("event_type") == "purchase", 1)).alias("total_orders"),
                sum(when(col("event_type") == "purchase", col("price"))).alias("lifetime_value"),
                max("event_time").alias("last_active_timestamp")
            )
    )

# --- AGG_BRAND_PERFORMANCE ---
@dlt.table(name="agg_brand_performance")
def agg_brand_performance():
    # Join Fact with Product Dim to get the Brand name
    return (
        dlt.read("fact_events")
            .join(dlt.read("dim_product"), "product_id")
            .groupBy("brand")
            .agg(
                sum(when(col("event_type") == "purchase", col("price"))).alias("brand_revenue"),
                count(when(col("event_type") == "view", 1)).alias("brand_views")
            )
    )