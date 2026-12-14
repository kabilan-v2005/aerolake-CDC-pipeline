import pandas as pd
from sqlalchemy import create_engine
import os

print("🔌 Connecting to PostgreSQL via SQLAlchemy...")

# SQLAlchemy connection string (the modern, supported way)
engine = create_engine("postgresql+psycopg2://olist_user:olist_pass@localhost:5432/olist_db")

# Map CSV filenames to their corresponding database tables
files_and_tables = [
    ("olist_customers_dataset.csv", "customers"),
    ("olist_sellers_dataset.csv", "sellers"),
    ("olist_products_dataset.csv", "products"),
    ("olist_orders_dataset.csv", "orders"),
    ("olist_order_items_dataset.csv", "order_items"),
    ("olist_order_payments_dataset.csv", "order_payments"),
    ("olist_order_reviews_dataset.csv", "order_reviews")
]

data_dir = "data"

for csv_file, table_name in files_and_tables:
    file_path = os.path.join(data_dir, csv_file)
    
    if not os.path.exists(file_path):
        print(f"⚠️  Skipping {csv_file} (File not found in {data_dir})")
        continue
    
    print(f"📥 Loading {csv_file} into '{table_name}'...")
    
    # Read CSV
    df = pd.read_csv(file_path)
    
    # Replace NaN with None so PostgreSQL accepts them as NULL
    df = df.where(pd.notnull(df), None)
    
    # Load to database using SQLAlchemy engine (the correct way)
    df.to_sql(table_name, engine, if_exists='append', index=False)
    print(f"   ✅ Successfully loaded {len(df)} rows.")

print("\n🎉 All data loaded successfully into PostgreSQL!")
