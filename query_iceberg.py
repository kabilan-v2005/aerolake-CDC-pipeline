import duckdb
import os
from dotenv import load_dotenv

load_dotenv()

bucket = os.getenv("S3_BUCKET")
region = os.getenv("AWS_REGION")
access_key = os.getenv("AWS_ACCESS_KEY_ID")
secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")

con = duckdb.connect(database=':memory:')

# Install and load S3 extension
con.execute("INSTALL httpfs;")
con.execute("LOAD httpfs;")

# Configure S3 access
con.execute(f"SET s3_region='{region}';")
con.execute(f"SET s3_access_key_id='{access_key}';")
con.execute(f"SET s3_secret_access_key='{secret_key}';")

print("🦆 Querying Iceberg data files directly from S3...\n")

# Read all parquet files in the data folder
query = f"""
    SELECT 
        order_id, 
        order_status, 
        op,
        ts_ms
    FROM read_parquet('s3://{bucket}/warehouse/bronze/orders/data/*.parquet')
    WHERE order_id LIKE '11111111%'
    ORDER BY ts_ms DESC;
"""

result = con.execute(query).fetchdf()
print(result.to_string(index=False))
print(f"\n📊 Total rows for this order: {len(result)}")
print("✅ If you see exactly 1 row with status='delivered', the MERGE worked!")

