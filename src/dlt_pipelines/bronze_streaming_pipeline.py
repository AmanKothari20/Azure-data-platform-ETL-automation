import dlt
from pyspark.sql.functions import (
    current_timestamp, col, input_file_name, to_timestamp,
    lower, trim, when, split, regexp_replace, lit,
    year, month, dayofmonth, hour, dayofweek,
    isnan, isnull
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, TimestampType
)
catalog_name = spark.conf.get("catalog", "ecommerce_analytics_dev")
env = spark.conf.get("env", "dev")
raw_path = f"abfss://bronze@ststretchassignment.dfs.core.windows.net/{env}/raw/"
checkpoint_base = f"abfss://bronze@ststretchassignment.dfs.core.windows.net/{env}/checkpoints/"

@dlt.table(
    name="events_raw",
    comment="Raw e-commerce events ingested from CSV files via Autoloader. No transformations applied.",
    table_properties={
        "quality": "bronze",
        "delta.enableChangeDataFeed": "true",
        "pipelines.autoOptimize.managed": "true",
    }
)
def events_raw():
    return (
        spark.readStream
            .format("cloudFiles")                         # Autoloader
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation",          # Schema inference + evolution
                    checkpoint_base + "schema/bronze/")
            .option("cloudFiles.inferColumnTypes", "false")  # We handle types ourselves
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # Handle new cols gracefully
            .option("header", "true")
            .load(raw_path)
            .withColumn("ingestion_timestamp", current_timestamp())
    )

@dlt.table(
    name="events_quarantine",
    comment="Rows rejected by Bronze quality checks. Dead letter queue for investigation.",
    table_properties={
        "quality": "quarantine",
        "delta.enableChangeDataFeed": "true",
    }
)
@dlt.expect_all({
    "has_event_time":  "event_time IS NOT NULL",
    "has_event_type":  "event_type IS NOT NULL",
    "has_product_id":  "product_id IS NOT NULL",
    "has_user_id":     "user_id IS NOT NULL",
})
def events_quarantine():
    # Read from Bronze and keep only rows that fail at least one check
    return (
        dlt.read_stream("events_raw")
            .filter(
                col("event_time").isNull() |
                col("event_type").isNull() |
                col("product_id").isNull() |
                col("user_id").isNull()
            )
            .withColumn("quarantine_reason",
                when(col("event_time").isNull(), "missing_event_time")
                .when(col("event_type").isNull(), "missing_event_type")
                .when(col("product_id").isNull(), "missing_product_id")
                .when(col("user_id").isNull(), "missing_user_id")
                .otherwise("unknown")
            )
            .withColumn("quarantined_at", current_timestamp())
    )
