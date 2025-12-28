# Quick Start Guide

## Complete Workflow: CSV → Features → Version Queries

### Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 2: Ingest CSV Data

```bash
python ingest_csv_data.py
```

**What happens:**
- Reads CSV files from `data/raw/`
- Creates Delta tables: `raw_transactions`, `raw_users`, `raw_products`
- Each ingestion is versioned (e.g., v1.0)

**Output:** Delta tables in `delta/feature_store/raw_*`

### Step 3: Compute Derived Features

```bash
python compute_features.py
```

**What happens:**
- Computes user features (aggregations from transactions)
- Computes product features (sales metrics)
- Computes category features (market share)
- Writes to versioned Delta tables
- Creates snapshots for baseline versions

**Output:** Delta tables in `delta/feature_store/user_features`, `product_features`, `category_features`

### Step 4: Query Historical Versions

```bash
python time_travel_queries.py
```

**What happens:**
- Demonstrates querying by version number
- Demonstrates querying by timestamp
- Demonstrates querying by tag/snapshot
- Shows version comparison
- Displays version history

## Example: Query a Specific Version

```python
from pyspark.sql import SparkSession
from data_versioning import DataVersioning

# Create Spark session
spark = SparkSession.builder \
    .appName("QueryVersion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Initialize versioning
versioning = DataVersioning(spark, base_path="delta/feature_store")

# Query version 0
df_v0 = versioning.read_table_at_version("user_features", version=0)
print(f"Rows at version 0: {df_v0.count()}")
df_v0.show()

# Query by tag
df_baseline = versioning.read_table_at_version("user_features", tag="baseline")
print(f"Rows at baseline: {df_baseline.count()}")
df_baseline.show()

# View history
history = versioning.get_table_history("user_features")
history.show()
```

## File Locations

- **Delta Tables**: `delta/feature_store/`
- **Raw CSV Data**: `data/raw/`
- **Version Metadata**: `delta/feature_store/_metadata/` and `delta/feature_store/_version_tags/`

## Next Steps

1. Run all three scripts in order
2. Explore the Delta table directories to see versioning metadata
3. Try different time travel queries
4. Create your own CSV files and ingest them
5. Compute custom features for your use case


