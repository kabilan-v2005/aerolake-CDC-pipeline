import pandas as pd
from sqlalchemy import create_engine

print("🔌 Connecting to fix order_reviews...")
engine = create_engine("postgresql+psycopg2://olist_user:olist_pass@localhost:5432/olist_db")

# Read the file
df = pd.read_csv("data/olist_order_reviews_dataset.csv")

# 1. Drop duplicate review_ids
df = df.drop_duplicates(subset=['review_id'], keep='first')

# 2. Clean NaN values
df = df.where(pd.notnull(df), None)

# 3. Load in small chunks (safer for large files)
df.to_sql("order_reviews", engine, if_exists='append', index=False, chunksize=1000, method='multi')

print(f"✅ Successfully loaded {len(df)} reviews into PostgreSQL!")
