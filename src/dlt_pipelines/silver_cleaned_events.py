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

@dlt.table(
    name="events_cleaned",
    table_properties={
        "quality": "silver",
        "delta.enableChangeDataFeed": "true"
    }
)
def events_cleaned():
    return (
        dlt.read_stream("bronze.events_raw")
        
        # 1. Standardize the data (Essential Cleaning)
        .withColumn("event_time", to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss z"))
        .withColumn("price", col("price").cast("double"))
        .withColumn("product_id", col("product_id").cast("long"))
        .withColumn("category_id", col("category_id").cast("long"))
        .withColumn("event_type", lower(trim(col("event_type"))))
        .withColumn("brand", lower(trim(col("brand"))))
        
        # 2. Deduplicate on a SMALL subset of columns
        # This is the secret! Spark only builds the index for these 4 columns
        # but it keeps the rest of the row data attached.
        .dropDuplicates(["user_id", "product_id", "event_type", "event_time"])
        
        # 3. Final Select: Bring back every column from Bronze + Audit
        .select(
            "event_time", "event_type", "product_id", "category_id", 
            "category_code", "brand", "price", "user_id", "user_session",
            "ingestion_timestamp", # From Bronze
            current_timestamp().alias("silver_processed_timestamp") # New for Silver
        )
    )