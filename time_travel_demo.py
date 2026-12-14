from pyspark.sql import SparkSession
import os
from dotenv import load_dotenv

load_dotenv()
bucket = os.getenv("S3_BUCKET")
region = os.getenv("AWS_REGION")

spark = SparkSession.builder \
    .appName("Iceberg-Time-Travel-Demo") \
    .config("spark.jars.packages",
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

print("⏰ ICEBERG TIME TRAVEL DEMO\n")
print("=" * 60)

# Show all snapshots (every version of the table)
print("\n📸 All Snapshots (Versions) of the Table:")
spark.sql("SELECT snapshot_id, timestamp_ms, operation, summary "
          "FROM aerolake.bronze.orders.snapshots").show(truncate=False)

# Query the CURRENT state
print("\n📍 CURRENT State (Latest Snapshot):")
spark.sql("""
    SELECT order_id, order_status 
    FROM aerolake.bronze.orders 
    WHERE order_id = '66666666-6666-6666-6666-666666666666'
""").show(truncate=False)

# Query the PAST state (before the update)
print("\n⏪ PAST State (Before the UPDATE):")
spark.sql("""
    SELECT order_id, order_status 
    FROM aerolake.bronze.orders 
    TIMESTAMP AS OF (SELECT min(timestamp_ms) FROM aerolake.bronze.orders.snapshots)
    WHERE order_id = '66666666-6666-6666-6666-666666666666'
""").show(truncate=False)

print("\n🎉 You just time-traveled through your data lake!")
print("This is impossible with traditional data warehouses!")
