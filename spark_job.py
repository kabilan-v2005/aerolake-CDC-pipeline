from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, LongType
import os
from dotenv import load_dotenv

# Load AWS credentials from .env file
load_dotenv()

bucket = os.getenv("S3_BUCKET")
region = os.getenv("AWS_REGION")

# ============================================
# PART 1: Create Spark Session with Iceberg + S3 + Kafka support
# ============================================
spark = SparkSession.builder \
    .appName("AeroLake-Kafka-to-Iceberg-Phase3") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "software.amazon.awssdk:bundle:2.20.160") \
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.aerolake", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.aerolake.type", "hadoop") \
    .config("spark.sql.catalog.aerolake.warehouse", f"s3a://{bucket}/warehouse") \
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY")) \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("✅ Spark session created with Iceberg + S3 support")

# ============================================
# PART 2: Create Database and Iceberg Table
# CRITICAL: order_id must be NOT NULL to be an identifier field
# ============================================
print("📦 Ensuring Iceberg database and table exist...")
spark.sql("CREATE DATABASE IF NOT EXISTS aerolake.bronze")

spark.sql("""
    CREATE TABLE IF NOT EXISTS aerolake.bronze.orders (
        order_id STRING NOT NULL,
        customer_id STRING,
        order_status STRING,
        order_purchase_timestamp LONG,
        order_approved_at LONG,
        order_delivered_carrier_date LONG,
        order_delivered_customer_date LONG,
        order_estimated_delivery_date LONG,
        op STRING,
        ts_ms LONG
    )
    USING iceberg
    TBLPROPERTIES (
        'format-version'='2',
        'write.upsert.enabled'='true',
        'identifier-fields'='order_id'
    )
""")
print("✅ Table 'aerolake.bronze.orders' is ready for Upserts with order_id as Primary Key.")

# ============================================
# PART 3: Define Debezium CDC Envelope Schema
# ============================================
debezium_schema = StructType([
    StructField("before", StructType([]), True),
    StructField("after", StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_purchase_timestamp", LongType(), True),
        StructField("order_approved_at", LongType(), True),
        StructField("order_delivered_carrier_date", LongType(), True),
        StructField("order_delivered_customer_date", LongType(), True),
        StructField("order_estimated_delivery_date", LongType(), True),
    ]), True),
    StructField("op", StringType(), True),
    StructField("ts_ms", LongType(), True),
])

# ============================================
# PART 4: Read from Kafka (Streaming Source)
# ============================================
print("📥 Reading from Kafka topic: olist.public.orders")
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "olist.public.orders") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# ============================================
# PART 5: Parse Debezium JSON Envelope
# ============================================
parsed_df = kafka_df \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), debezium_schema).alias("data")) \
    .select("data.after.*", "data.op", "data.ts_ms")

# ============================================
# PART 6: foreachBatch Logic (Industry-Grade Pattern)
# - Routes bad data to Dead Letter Queue (DLQ)
# - Uses Iceberg MERGE for idempotent upserts
# ============================================
def process_batch(batch_df, batch_id):
    print(f"\n--- Processing Micro-Batch ID: {batch_id} ---")

    # 1. DEAD LETTER QUEUE: Catch malformed records
    bad_df = batch_df.filter(col("order_id").isNull() | col("order_status").isNull())
    bad_count = bad_df.count()

    if bad_count > 0:
        print(f"⚠️  Found {bad_count} bad records. Routing to Quarantine DLQ...")
        bad_df.write.format("parquet").mode("append") \
            .save(f"s3a://{bucket}/warehouse/quarantine/orders/")

    # 2. PROCESS GOOD DATA
    good_df = batch_df.filter(col("order_id").isNotNull() & col("order_status").isNotNull())
    good_count = good_df.count()

    if good_count > 0:
        print(f"✅ Processing {good_count} good records. Performing Iceberg MERGE...")

        # Use Global Temp View to bypass foreachBatch scoping issues
        good_df.createOrReplaceGlobalTempView("cdc_updates")

        # Iceberg MERGE (Upsert) with explicit column list
        good_df.sparkSession.sql("""
            MERGE INTO aerolake.bronze.orders AS target
            USING global_temp.cdc_updates AS source
            ON target.order_id = source.order_id
            WHEN MATCHED AND source.op = 'd' THEN
                DELETE
            WHEN MATCHED THEN
                UPDATE SET
                    target.customer_id = source.customer_id,
                    target.order_status = source.order_status,
                    target.order_purchase_timestamp = source.order_purchase_timestamp,
                    target.order_approved_at = source.order_approved_at,
                    target.order_delivered_carrier_date = source.order_delivered_carrier_date,
                    target.order_delivered_customer_date = source.order_delivered_customer_date,
                    target.order_estimated_delivery_date = source.order_estimated_delivery_date,
                    target.op = source.op,
                    target.ts_ms = source.ts_ms
            WHEN NOT MATCHED THEN
                INSERT (order_id, customer_id, order_status, order_purchase_timestamp,
                        order_approved_at, order_delivered_carrier_date,
                        order_delivered_customer_date, order_estimated_delivery_date,
                        op, ts_ms)
                VALUES (source.order_id, source.customer_id, source.order_status,
                        source.order_purchase_timestamp, source.order_approved_at,
                        source.order_delivered_carrier_date, source.order_delivered_customer_date,
                        source.order_estimated_delivery_date, source.op, source.ts_ms)
        """)
        print("✅ Iceberg MERGE completed successfully.")
    else:
        print("ℹ️  No good records to process in this batch.")

# ============================================
# PART 7: Start the Streaming Query
# ============================================
print("📤 Starting Streaming Query with foreachBatch...")

query = parsed_df.writeStream \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", "/tmp/checkpoints/orders_phase3") \
    .trigger(availableNow=True) \
    .start()

print("⏳ Processing data...")
query.awaitTermination()
print("🎉 Phase 3 Complete! Data Lakehouse is fully operational.")
