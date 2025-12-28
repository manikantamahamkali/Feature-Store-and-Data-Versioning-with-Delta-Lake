# Expected Script Outputs

This document shows what the output looks like when running the scripts with proper Spark/Delta Lake setup.

## 1. CSV Ingestion (`python ingest_csv_data.py`)

```
============================================================
Ingesting CSV: data/raw/transactions.csv
Target Delta Table: raw_transactions
============================================================
Rows read from CSV: 30
Schema:
root
 |-- transaction_id: string (nullable = true)
 |-- user_id: string (nullable = true)
 |-- product_id: string (nullable = true)
 |-- amount: double (nullable = true)
 |-- quantity: integer (nullable = true)
 |-- transaction_date: string (nullable = true)
 |-- category: string (nullable = true)

Sample data:
+--------------+--------+----------+-------+--------+----------------+----------+
|transaction_id|user_id |product_id|amount |quantity|transaction_date|category  |
+--------------+--------+----------+-------+--------+----------------+----------+
|txn_001       |user_001|prod_001  |29.99  |1       |2024-01-15      |electronics|
|txn_002       |user_002|prod_002  |15.50  |2       |2024-01-16      |food      |
|txn_003       |user_001|prod_003  |45.00  |1       |2024-01-17      |clothing  |
|txn_004       |user_003|prod_001  |29.99  |1       |2024-01-18      |electronics|
|txn_005       |user_002|prod_004  |120.00 |1       |2024-01-19      |electronics|
+--------------+--------+----------+-------+--------+----------------+----------+
only showing top 5 rows

Creating new Delta table: raw_transactions
Feature group 'raw_transactions' created successfully
Features written to 'raw_transactions' in append mode

✓ Successfully ingested data to 'raw_transactions' with version 'v1.0'

============================================================
Ingesting CSV: data/raw/users.csv
Target Delta Table: raw_users
============================================================
Rows read from CSV: 6
...

✓ Successfully ingested data to 'raw_users' with version 'v1.0'

============================================================
Ingesting CSV: data/raw/products.csv
Target Delta Table: raw_products
============================================================
Rows read from CSV: 19
...

✓ Successfully ingested data to 'raw_products' with version 'v1.0'

============================================================
CSV Ingestion Complete!
============================================================
```

## 2. Feature Computation (`python compute_features.py`)

```
============================================================
FEATURE COMPUTATION PIPELINE
============================================================

============================================================
Computing User Features
============================================================
Raw transactions count: 30

Computed user features:
+--------+-----------+---------------------+-----------------+---------------------+---------------------+--------------------------+-----------------+---------------------------+------------+
|user_id |total_spent|avg_transaction_amount|transaction_count|max_transaction_amount|min_transaction_amount|unique_products_purchased|unique_categories|days_since_last_transaction|user_segment|
+--------+-----------+---------------------+-----------------+---------------------+---------------------+--------------------------+-----------------+---------------------------+------------+
|user_001|479.73     |79.955               |6                |250.0                |8.99                 |6                        |4                |26                         |low_value   |
|user_002|627.49     |125.498              |5                |350.0                |12.5                 |6                        |4                |15                         |medium_value|
|user_003|724.98     |181.245              |4                |420.0                |29.99                |4                        |3                |13                         |medium_value|
|user_004|265.49     |66.3725              |4                |180.0                |15.5                 |4                        |3                |9                          |low_value   |
|user_005|127.49     |42.49666666666667    |3                |45.0                 |15.5                 |3                        |3                |8                          |low_value   |
+--------+-----------+---------------------+-----------------+---------------------+---------------------+--------------------------+-----------------+---------------------------+------------+
only showing top 5 rows

✓ User features written with version 'v1.0'

============================================================
Computing Product Features
============================================================
Raw transactions count: 30

Computed product features:
+----------+-------------+-------------------+---------------+----------+-----------------+---------------+--------------+----------------+
|product_id|total_revenue|total_quantity_sold|avg_sale_price |sale_count|unique_customers|max_sale_price |min_sale_price|performance_score|
+----------+-------------+-------------------+---------------+----------+-----------------+---------------+--------------+----------------+
|prod_001  |89.97        |3                  |29.99          |3         |3               |29.99          |29.99         |0.3897          |
|prod_002  |62.0         |8                  |15.5           |4         |4               |15.5           |15.5          |0.42            |
|prod_003  |135.0        |4                  |45.0           |4         |3               |45.0           |45.0          |0.435           |
|prod_004  |360.0        |3                  |120.0          |3         |3               |120.0          |120.0         |0.63            |
|prod_005  |8.99         |1                  |8.99           |1         |1               |8.99           |8.99          |0.0899          |
+----------+-------------+-------------------+---------------+----------+-----------------+---------------+--------------+----------------+
only showing top 5 rows

✓ Product features written with version 'v1.0'

============================================================
Computing Category Features
============================================================
Raw transactions count: 30

Computed category features:
+-----------+----------------+-----------------+------------------+--------------------------+-------------------------+------------------------+------------------+
|category   |category_revenue|category_quantity|avg_category_price|category_transaction_count|category_unique_customers|category_unique_products|market_share_pct  |
+-----------+----------------+-----------------+------------------+--------------------------+-------------------------+------------------------+------------------+
|electronics|1089.96         |9                |121.10666666666667|9                         |5                        |6                       |54.49799999999999 |
|food       |81.25           |8                |10.15625          |8                         |4                        |3                       |4.0625            |
|clothing   |260.5           |5                |52.1              |5                         |4                        |4                       |13.025            |
|books      |70.97           |4                |17.7425           |4                         |3                        |3                       |3.5485            |
+-----------+----------------+-----------------+------------------+--------------------------+-------------------------+------------------------+------------------+

✓ Category features written with version 'v1.0'

============================================================
Creating Snapshots
============================================================
Snapshot 'baseline' created for table 'user_features' at version 0
Snapshot 'baseline' created for table 'product_features' at version 0
Snapshot 'baseline' created for table 'category_features' at version 0

============================================================
Feature Computation Complete!
============================================================

Next steps:
1. Run time_travel_queries.py to see version queries
2. Or use the Feature Store API to query different versions
```

## 3. Time Travel Queries (`python time_travel_queries.py`)

```
======================================================================
TIME TRAVEL QUERIES DEMONSTRATION
======================================================================

1. VERSION HISTORY
----------------------------------------------------------------------
Getting version history for 'user_features':
+-------+-------------------+---------+--------------------------------+
|version|timestamp          |operation|operationParameters            |
+-------+-------------------+---------+--------------------------------+
|0      |2024-12-26 13:30:15|WRITE    |{mode -> Append, partitionBy -> []}|
+-------+-------------------+---------+--------------------------------+

Available versions: [0]
Available timestamps: ['2024-12-26 13:30:15.123456']

2. QUERY BY VERSION NUMBER
----------------------------------------------------------------------
Querying user_features at version 0:
Row count at version 0: 6
+--------+-----------+---------------------+-----------------+---------------------+---------------------+--------------------------+-----------------+---------------------------+------------+
|user_id |total_spent|avg_transaction_amount|transaction_count|max_transaction_amount|min_transaction_amount|unique_products_purchased|unique_categories|days_since_last_transaction|user_segment|
+--------+-----------+---------------------+-----------------+---------------------+---------------------+--------------------------+-----------------+---------------------------+------------+
|user_001|479.73     |79.955               |6                |250.0                |8.99                 |6                        |4                |26                         |low_value   |
|user_002|627.49     |125.498              |5                |350.0                |12.5                 |6                        |4                |15                         |medium_value|
|user_003|724.98     |181.245              |4                |420.0                |29.99                |4                        |3                |13                         |medium_value|
+--------+-----------+---------------------+-----------------+---------------------+---------------------+--------------------------+-----------------+---------------------------+------------+
only showing top 3 rows

Querying user_features at version 0 (latest):
Row count at latest version: 6
...

3. QUERY BY TIMESTAMP
----------------------------------------------------------------------
Querying user_features at timestamp: 2024-12-26 13:30:15
Row count at timestamp 2024-12-26 13:30:15: 6
...

4. QUERY BY TAG
----------------------------------------------------------------------
Available tags:
+------------+-------+------------------+-------------------+----------+
|tag_name    |version|description       |created_at         |created_by|
+------------+-------+------------------+-------------------+----------+
|baseline    |0      |Initial user fe...|2024-12-26 13:30:15|system    |
+------------+-------+------------------+-------------------+----------+

Querying user_features with tag 'baseline':
Row count with tag 'baseline': 6
...

5. VERSION COMPARISON
----------------------------------------------------------------------
Comparing version 0 vs version 0:
Comparison Results:
  version1: 0
  version2: 0
  row_count_v1: 6
  row_count_v2: 6
  row_count_diff: 0
  columns_v1: ['user_id', 'total_spent', 'avg_transaction_amount', ...]
  columns_v2: ['user_id', 'total_spent', 'avg_transaction_amount', ...]
  added_columns: []
  removed_columns: []
  common_columns: ['user_id', 'total_spent', ...]

6. USING FEATURE STORE API WITH VERSION FILTER
----------------------------------------------------------------------
Features at version 'v1.0':
Row count: 6
...

7. DIRECT DELTA LAKE TIME TRAVEL SYNTAX
----------------------------------------------------------------------
You can also use Delta Lake's native time travel syntax:

  # By version:
  spark.read.format('delta').option('versionAsOf', 0).load('delta/feature_store/user_features')

  # By timestamp:
  spark.read.format('delta').option('timestampAsOf', '2024-01-01 00:00:00').load('delta/feature_store/user_features')

Direct query result (version 0): 6 rows

======================================================================
TIME TRAVEL DEMONSTRATION COMPLETE
======================================================================

======================================================================
FEATURE EVOLUTION ANALYSIS
======================================================================

Feature statistics across versions:

Version 0:
  Row count: 6
  Column count: 10
  Columns: user_id, total_spent, avg_transaction_amount, transaction_count, max_transaction_amount...
```

## Directory Structure After Running Scripts

```
delta/
└── feature_store/
    ├── raw_transactions/          # Delta table directory
    │   ├── _delta_log/            # Version history logs
    │   └── part-*.parquet         # Data files
    ├── raw_users/
    ├── raw_products/
    ├── user_features/
    ├── product_features/
    ├── category_features/
    ├── _metadata/
    │   └── feature_groups/        # Metadata table
    └── _version_tags/             # Version tags table
```

## Key Points

1. **CSV Ingestion**: Creates Delta tables with version tags (v1.0)
2. **Feature Computation**: Computes aggregations and writes to versioned tables
3. **Time Travel**: Can query any version using version number, timestamp, or tag
4. **Version History**: Delta Lake automatically tracks all changes in `_delta_log/`
5. **Snapshots**: Tags allow easy reference to specific versions


