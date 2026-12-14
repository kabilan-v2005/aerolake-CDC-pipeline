from pyspark.sql import SparkSession
import os
from dotenv import load_dotenv

load_dotenv()
bucket = os.getenv("S3_BUCKET")
region = os.getenv("AWS_REGION")

spark = SparkSession.builder \
    .appName("Verify-Iceberg-Merge") \
    .config("spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "software.amazon.awssdk:bundle:2.20.160") \
    .config("spark.sql.catalog.aerolake", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.aerolake.type", "hadoop") \
    .config("spark.sql.catalog.aerolake.warehouse", f"s3a://{bucket}/warehouse") \
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID")) \
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY")) \
    .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

print("🔍 Querying Iceberg table (respects Delete Files, shows TRUE state):\n")

spark.sql("""
    SELECT order_id, order_status, op, ts_ms 
    FROM aerolake.bronze.orders 
    WHERE order_id = '66666666-6666-6666-6666-666666666666'
""").show(truncate=False)

print("✅ If you see exactly 1 row with status='delivered', Phase 3 is COMPLETE!")
