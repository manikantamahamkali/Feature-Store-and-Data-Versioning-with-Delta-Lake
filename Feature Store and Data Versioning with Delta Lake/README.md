# Feature Store and Data Versioning with Delta Lake

A comprehensive Feature Store implementation using PySpark and Delta Lake, providing feature storage, versioning, and retrieval capabilities for machine learning workflows.

## Features

- **Feature Store**: Store and manage ML features with Delta Lake backend
- **Data Versioning**: Full version control with time travel, snapshots, and rollback capabilities
- **ACID Transactions**: Delta Lake ensures data consistency and reliability
- **Feature Views**: Create joined views from multiple feature groups
- **Metadata Management**: Track feature groups with schema and version information
- **Time Travel**: Query historical versions of data using timestamps or version numbers

## Technologies

- **PySpark 3.5.0**: Distributed data processing
- **Delta Lake 3.0.0**: ACID transactions and time travel for data lakes
- **Python 3.8+**: Core programming language

## Project Structure

```
.
├── feature_store.py          # Main FeatureStore class implementation
├── data_versioning.py        # Data versioning utilities
├── ingest_csv_data.py        # CSV ingestion script
├── compute_features.py       # Feature computation script
├── time_travel_queries.py    # Time travel queries demonstration
├── example_usage.py          # Example usage script
├── feature_utils.py          # Feature engineering utilities
├── requirements.txt          # Python dependencies
├── data/
│   └── raw/                  # Sample CSV data files
│       ├── transactions.csv
│       ├── users.csv
│       └── products.csv
└── README.md                 # This file
```

## Installation

1. **Install Python dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Ensure Java 8 or 11 is installed** (required for Spark):
   ```bash
   java -version
   ```

3. **Set up Spark** (if not already installed):
   - Download Spark from https://spark.apache.org/downloads.html
   - Set `SPARK_HOME` environment variable
   - Add Spark binaries to your PATH

## Quick Start

### Step 1: Ingest Raw CSV Data

Ingest raw CSV files into Delta tables:

```bash
python ingest_csv_data.py
```

This script will:
- Read CSV files from `data/raw/` directory
- Create Delta tables for each CSV file
- Add version metadata to track ingestion versions

**Sample CSV files included:**
- `data/raw/transactions.csv` - Transaction data
- `data/raw/users.csv` - User data
- `data/raw/products.csv` - Product catalog data

### Step 2: Compute Derived Features

Compute aggregated features from raw data:

```bash
python compute_features.py
```

This script computes:
- **User Features**: Aggregated user statistics (total spent, transaction count, etc.)
- **Product Features**: Product performance metrics (revenue, sales count, etc.)
- **Category Features**: Category-level aggregations (market share, revenue, etc.)

All computed features are written to versioned Delta tables with version tags.

### Step 3: Query Historical Versions

Demonstrate time travel queries:

```bash
python time_travel_queries.py
```

This shows how to:
- Query data by version number
- Query data by timestamp
- Query data by tag/snapshot
- Compare different versions

### 1. Basic Feature Store Usage

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from feature_store import FeatureStore

# Create Spark session
spark = SparkSession.builder \
    .appName("FeatureStore") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Initialize Feature Store
fs = FeatureStore(spark, base_path="delta/feature_store")

# Define schema
schema = StructType([
    StructField("user_id", StringType(), False),
    StructField("age", IntegerType(), True),
    StructField("city", StringType(), True)
])

# Create feature group
fs.create_feature_group(
    "user_features",
    schema,
    description="User demographic features",
    partition_cols=["city"]
)

# Write features
df = spark.createDataFrame([
    {"user_id": "user_1", "age": 25, "city": "NYC"},
    {"user_id": "user_2", "age": 30, "city": "SF"}
])

fs.write_features("user_features", df, mode="append", version="v1.0")

# Read features
features = fs.read_features("user_features")
features.show()
```

### 2. Data Versioning

```python
from data_versioning import DataVersioning

# Initialize versioning
versioning = DataVersioning(spark, base_path="delta/feature_store")

# Create a snapshot
versioning.create_snapshot("user_features", "baseline", "Initial version")

# Read at specific version
baseline_data = versioning.read_table_at_version("user_features", tag="baseline")

# Compare versions
comparison = versioning.compare_versions(
    "user_features",
    tag1="baseline",
    tag2="after_update"
)

# Get version history
history = versioning.get_table_history("user_features", limit=10)
history.show()
```

### 4. Running the Complete Example

```bash
python example_usage.py
```

This will demonstrate:
- Creating feature groups
- Writing and reading features
- Creating snapshots
- Version comparison
- Feature view creation
- And more...

## How to Query Different Versions

Delta Lake provides powerful time travel capabilities. Here are the main ways to query historical versions:

### Method 1: Query by Version Number

```python
from data_versioning import DataVersioning

versioning = DataVersioning(spark, base_path="delta/feature_store")

# Query version 0 (first version)
df_v0 = versioning.read_table_at_version("user_features", version=0)

# Query version 5
df_v5 = versioning.read_table_at_version("user_features", version=5)
```

### Method 2: Query by Timestamp

```python
# Query data as it existed at a specific timestamp
df = versioning.read_table_at_version(
    "user_features",
    timestamp="2024-01-15 10:30:00"
)
```

### Method 3: Query by Tag/Snapshot

```python
# First create a snapshot
versioning.create_snapshot("user_features", "baseline", "Initial version")

# Then query by tag
df = versioning.read_table_at_version("user_features", tag="baseline")
```

### Method 4: Direct Delta Lake Syntax

```python
# By version number
df = spark.read.format("delta") \
    .option("versionAsOf", 0) \
    .load("delta/feature_store/user_features")

# By timestamp
df = spark.read.format("delta") \
    .option("timestampAsOf", "2024-01-15 10:30:00") \
    .load("delta/feature_store/user_features")
```

### Method 5: Using Feature Store API

```python
from feature_store import FeatureStore

fs = FeatureStore(spark, base_path="delta/feature_store")

# Read with version filter
df = fs.read_features("user_features", version="v1.0")

# Read with timestamp
df = fs.read_features("user_features", timestamp="2024-01-15 10:30:00")
```

### View Version History

```python
# Get all versions
history = versioning.get_table_history("user_features", limit=20)
history.show()

# List all tags/snapshots
tags = versioning.list_tags("user_features")
tags.show()
```

### Compare Versions

```python
# Compare two versions
comparison = versioning.compare_versions(
    "user_features",
    version1=0,
    version2=5
)

# Or compare by tags
comparison = versioning.compare_versions(
    "user_features",
    tag1="baseline",
    tag2="after_update"
)
```

## Complete Workflow Example

Here's a complete workflow from ingestion to version querying:

```python
from pyspark.sql import SparkSession
from feature_store import FeatureStore
from data_versioning import DataVersioning

# 1. Create Spark session
spark = SparkSession.builder \
    .appName("FeatureStore") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# 2. Initialize Feature Store and Versioning
fs = FeatureStore(spark, base_path="delta/feature_store")
versioning = DataVersioning(spark, base_path="delta/feature_store")

# 3. Ingest CSV (or use ingest_csv_data.py)
# ... ingestion code ...

# 4. Compute features (or use compute_features.py)
# ... feature computation code ...

# 5. Create snapshot
versioning.create_snapshot("user_features", "v1_baseline", "Baseline features")

# 6. Query historical version
baseline_features = versioning.read_table_at_version("user_features", tag="v1_baseline")

# 7. View history
history = versioning.get_table_history("user_features")
history.show()
```

## API Reference

### FeatureStore Class

#### `create_feature_group(feature_group_name, schema, description=None, partition_cols=None)`
Create a new feature group (Delta table).

**Parameters:**
- `feature_group_name` (str): Name of the feature group
- `schema` (StructType): Spark schema for the feature group
- `description` (str, optional): Description of the feature group
- `partition_cols` (list, optional): List of partition columns

#### `write_features(feature_group_name, df, mode='append', version=None)`
Write features to a feature group.

**Parameters:**
- `feature_group_name` (str): Name of the feature group
- `df` (DataFrame): Spark DataFrame with features
- `mode` (str): Write mode ('append', 'overwrite', 'merge')
- `version` (str, optional): Version tag for this write

#### `read_features(feature_group_name, version=None, timestamp=None, filters=None)`
Read features from a feature group.

**Parameters:**
- `feature_group_name` (str): Name of the feature group
- `version` (str, optional): Version tag to read
- `timestamp` (str, optional): Timestamp for time travel (format: 'YYYY-MM-DD HH:MM:SS')
- `filters` (dict, optional): Dictionary of column filters

**Returns:** Spark DataFrame

#### `create_feature_view(view_name, feature_groups, join_keys, select_columns=None)`
Create a feature view by joining multiple feature groups.

**Parameters:**
- `view_name` (str): Name of the feature view
- `feature_groups` (list): List of feature group names to join
- `join_keys` (dict): Dictionary mapping feature group to join key column
- `select_columns` (list, optional): List of columns to select

**Returns:** Spark DataFrame

### DataVersioning Class

#### `create_snapshot(table_name, tag_name, description=None)`
Create a tagged snapshot of a table at current version.

**Parameters:**
- `table_name` (str): Name of the table/feature group
- `tag_name` (str): Tag name for this snapshot
- `description` (str, optional): Description

#### `read_table_at_version(table_name, version=None, timestamp=None, tag=None)`
Read table at a specific version, timestamp, or tag.

**Parameters:**
- `table_name` (str): Name of the table
- `version` (int, optional): Version number
- `timestamp` (str, optional): Timestamp string
- `tag` (str, optional): Tag name

**Returns:** Spark DataFrame

#### `compare_versions(table_name, version1=None, version2=None, tag1=None, tag2=None)`
Compare two versions of a table.

**Returns:** Dictionary with comparison statistics

#### `rollback_to_version(table_name, version=None, tag=None, create_backup=True)`
Rollback table to a previous version.

## Delta Lake Features Used

1. **ACID Transactions**: Ensures data consistency
2. **Time Travel**: Query historical versions using timestamps or version numbers
3. **Schema Evolution**: Automatic schema handling
4. **Upsert Operations**: Merge capabilities for feature updates
5. **Version History**: Track all changes to feature groups

## Use Cases

- **ML Feature Management**: Centralized storage for ML features
- **Feature Lineage**: Track feature versions and changes
- **A/B Testing**: Compare feature sets across experiments
- **Data Auditing**: Maintain historical records of feature changes
- **Rollback Capabilities**: Revert to previous feature versions if needed

## Best Practices

1. **Version Tagging**: Always tag important versions with meaningful names
2. **Partitioning**: Use partition columns for better query performance
3. **Schema Validation**: Define schemas upfront to catch errors early
4. **Backup Before Rollback**: Always create backups before rollback operations
5. **Metadata Documentation**: Provide clear descriptions for feature groups

## Troubleshooting

### Common Issues

1. **Delta Lake not found**: Ensure `delta-spark` is installed and Spark is configured correctly
2. **Java version**: Spark requires Java 8 or 11
3. **Path issues**: Ensure write permissions for the base_path directory

### Debugging

Enable Spark logging to see detailed execution:
```python
spark.sparkContext.setLogLevel("DEBUG")
```

## License

This project is provided as-is for educational and demonstration purposes.

## Deliverables

This project includes all required deliverables:

### 1. PySpark Scripts for Ingestion and Feature Computation
- **`ingest_csv_data.py`**: Ingests raw CSV data into Delta tables with versioning
- **`compute_features.py`**: Computes derived features (aggregations) and writes to versioned Delta tables
- **`time_travel_queries.py`**: Demonstrates time travel queries for historical versions

### 2. Delta Table Directories with Versioning Metadata
- All Delta tables are stored in `delta/feature_store/` directory
- Each table maintains version history automatically via Delta Lake
- Version metadata is tracked in `delta/feature_store/_metadata/` and `delta/feature_store/_version_tags/`

### 3. README with Version Query Instructions
- Complete documentation on how to query different versions
- Multiple methods demonstrated (version number, timestamp, tags)
- Step-by-step workflow from ingestion to version querying

### Sample Data
- `data/raw/transactions.csv`: 30 sample transactions
- `data/raw/users.csv`: 6 sample users
- `data/raw/products.csv`: 19 sample products

## Quick Reference: Querying Versions

| Method | Code Example |
|--------|-------------|
| **By Version Number** | `versioning.read_table_at_version("table", version=0)` |
| **By Timestamp** | `versioning.read_table_at_version("table", timestamp="2024-01-15 10:30:00")` |
| **By Tag** | `versioning.read_table_at_version("table", tag="baseline")` |
| **Direct Delta Syntax** | `spark.read.format("delta").option("versionAsOf", 0).load("path")` |
| **View History** | `versioning.get_table_history("table", limit=10)` |
| **Compare Versions** | `versioning.compare_versions("table", version1=0, version2=5)` |

## Contributing

Feel free to extend this implementation with:
- Feature validation rules
- Feature monitoring and quality checks
- Integration with ML frameworks (MLflow, etc.)
- REST API for feature serving
- Feature discovery and search capabilities

