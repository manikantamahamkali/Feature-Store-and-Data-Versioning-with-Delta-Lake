"""
Feature Computation Script
Computes derived features (aggregations) and writes to versioned Delta tables
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, avg, count, max as spark_max, 
    min as spark_min, countDistinct, when, datediff, 
    current_date, to_date, lit
)
from feature_store import FeatureStore
from data_versioning import DataVersioning
from datetime import datetime
import os


def create_spark_session():
    """Create and configure Spark session with Delta Lake support."""
    spark = SparkSession.builder \
        .appName("FeatureComputation") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.warehouse.dir", "spark-warehouse") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def compute_user_features(spark: SparkSession, version: str = None):
    """
    Compute aggregated user features from raw transaction data.
    
    Args:
        spark: SparkSession instance
        version: Version tag for the computed features
    """
    print(f"\n{'='*60}")
    print("Computing User Features")
    print(f"{'='*60}")
    
    feature_store = FeatureStore(spark, base_path="delta/feature_store")
    
    # Read raw transactions
    transactions = feature_store.read_features("raw_transactions")
    print(f"Raw transactions count: {transactions.count()}")
    
    # Compute user-level aggregations
    user_features = transactions.groupBy("user_id").agg(
        spark_sum("amount").alias("total_spent"),
        avg("amount").alias("avg_transaction_amount"),
        count("transaction_id").alias("transaction_count"),
        spark_max("amount").alias("max_transaction_amount"),
        spark_min("amount").alias("min_transaction_amount"),
        countDistinct("product_id").alias("unique_products_purchased"),
        countDistinct("category").alias("unique_categories")
    )
    
    # Add recency feature (days since last transaction)
    latest_transactions = transactions.groupBy("user_id").agg(
        spark_max("transaction_date").alias("last_transaction_date")
    )
    
    user_features = user_features.join(latest_transactions, on="user_id", how="left")
    user_features = user_features.withColumn(
        "days_since_last_transaction",
        datediff(current_date(), to_date(col("last_transaction_date"), "yyyy-MM-dd"))
    )
    user_features = user_features.drop("last_transaction_date")
    
    # Add user segment based on total spending
    user_features = user_features.withColumn(
        "user_segment",
        when(col("total_spent") >= 1000, "high_value")
        .when(col("total_spent") >= 500, "medium_value")
        .otherwise("low_value")
    )
    
    print("\nComputed user features:")
    user_features.show(10)
    
    # Write to Delta table
    version_tag = version or f"v{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    # Create feature group if it doesn't exist
    table_path = os.path.join("delta/feature_store", "user_features")
    if not os.path.exists(table_path):
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
        schema = StructType([
            StructField("user_id", StringType(), False),
            StructField("total_spent", DoubleType(), True),
            StructField("avg_transaction_amount", DoubleType(), True),
            StructField("transaction_count", IntegerType(), True),
            StructField("max_transaction_amount", DoubleType(), True),
            StructField("min_transaction_amount", DoubleType(), True),
            StructField("unique_products_purchased", IntegerType(), True),
            StructField("unique_categories", IntegerType(), True),
            StructField("days_since_last_transaction", IntegerType(), True),
            StructField("user_segment", StringType(), True)
        ])
        
        feature_store.create_feature_group(
            "user_features",
            schema,
            description="Aggregated user features computed from transactions"
        )
    
    feature_store.write_features("user_features", user_features, mode="overwrite", version=version_tag)
    
    print(f"\n✓ User features written with version '{version_tag}'")
    
    return user_features


def compute_product_features(spark: SparkSession, version: str = None):
    """
    Compute aggregated product features from raw transaction data.
    
    Args:
        spark: SparkSession instance
        version: Version tag for the computed features
    """
    print(f"\n{'='*60}")
    print("Computing Product Features")
    print(f"{'='*60}")
    
    feature_store = FeatureStore(spark, base_path="delta/feature_store")
    
    # Read raw transactions
    transactions = feature_store.read_features("raw_transactions")
    
    # Compute product-level aggregations
    product_features = transactions.groupBy("product_id").agg(
        spark_sum("amount").alias("total_revenue"),
        spark_sum("quantity").alias("total_quantity_sold"),
        avg("amount").alias("avg_sale_price"),
        count("transaction_id").alias("sale_count"),
        countDistinct("user_id").alias("unique_customers"),
        spark_max("amount").alias("max_sale_price"),
        spark_min("amount").alias("min_sale_price")
    )
    
    # Add product performance score
    product_features = product_features.withColumn(
        "performance_score",
        (col("total_revenue") / 1000.0) + (col("unique_customers") / 10.0)
    )
    
    print("\nComputed product features:")
    product_features.show(10)
    
    # Write to Delta table
    version_tag = version or f"v{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    # Create feature group if it doesn't exist
    table_path = os.path.join("delta/feature_store", "product_features")
    if not os.path.exists(table_path):
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
        schema = StructType([
            StructField("product_id", StringType(), False),
            StructField("total_revenue", DoubleType(), True),
            StructField("total_quantity_sold", IntegerType(), True),
            StructField("avg_sale_price", DoubleType(), True),
            StructField("sale_count", IntegerType(), True),
            StructField("unique_customers", IntegerType(), True),
            StructField("max_sale_price", DoubleType(), True),
            StructField("min_sale_price", DoubleType(), True),
            StructField("performance_score", DoubleType(), True)
        ])
        
        feature_store.create_feature_group(
            "product_features",
            schema,
            description="Aggregated product features computed from transactions"
        )
    
    feature_store.write_features("product_features", product_features, mode="overwrite", version=version_tag)
    
    print(f"\n✓ Product features written with version '{version_tag}'")
    
    return product_features


def compute_category_features(spark: SparkSession, version: str = None):
    """
    Compute aggregated category features from raw transaction data.
    
    Args:
        spark: SparkSession instance
        version: Version tag for the computed features
    """
    print(f"\n{'='*60}")
    print("Computing Category Features")
    print(f"{'='*60}")
    
    feature_store = FeatureStore(spark, base_path="delta/feature_store")
    
    # Read raw transactions
    transactions = feature_store.read_features("raw_transactions")
    
    # Compute category-level aggregations
    category_features = transactions.groupBy("category").agg(
        spark_sum("amount").alias("category_revenue"),
        spark_sum("quantity").alias("category_quantity"),
        avg("amount").alias("avg_category_price"),
        count("transaction_id").alias("category_transaction_count"),
        countDistinct("user_id").alias("category_unique_customers"),
        countDistinct("product_id").alias("category_unique_products")
    )
    
    # Add category market share (as percentage)
    total_revenue = transactions.agg(spark_sum("amount").alias("total")).collect()[0][0]
    category_features = category_features.withColumn(
        "market_share_pct",
        (col("category_revenue") / total_revenue) * 100
    )
    
    print("\nComputed category features:")
    category_features.show()
    
    # Write to Delta table
    version_tag = version or f"v{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    # Create feature group if it doesn't exist
    table_path = os.path.join("delta/feature_store", "category_features")
    if not os.path.exists(table_path):
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
        schema = StructType([
            StructField("category", StringType(), False),
            StructField("category_revenue", DoubleType(), True),
            StructField("category_quantity", IntegerType(), True),
            StructField("avg_category_price", DoubleType(), True),
            StructField("category_transaction_count", IntegerType(), True),
            StructField("category_unique_customers", IntegerType(), True),
            StructField("category_unique_products", IntegerType(), True),
            StructField("market_share_pct", DoubleType(), True)
        ])
        
        feature_store.create_feature_group(
            "category_features",
            schema,
            description="Aggregated category features computed from transactions"
        )
    
    feature_store.write_features("category_features", category_features, mode="overwrite", version=version_tag)
    
    print(f"\n✓ Category features written with version '{version_tag}'")
    
    return category_features


def main():
    """Main feature computation function."""
    spark = create_spark_session()
    
    versioning = DataVersioning(spark, base_path="delta/feature_store")
    
    print("\n" + "="*60)
    print("FEATURE COMPUTATION PIPELINE")
    print("="*60)
    
    # Compute features with version tags
    version_v1 = "v1.0"
    
    user_features_v1 = compute_user_features(spark, version=version_v1)
    product_features_v1 = compute_product_features(spark, version=version_v1)
    category_features_v1 = compute_category_features(spark, version=version_v1)
    
    # Create snapshots
    print("\n" + "="*60)
    print("Creating Snapshots")
    print("="*60)
    
    versioning.create_snapshot("user_features", "baseline", "Initial user features v1.0")
    versioning.create_snapshot("product_features", "baseline", "Initial product features v1.0")
    versioning.create_snapshot("category_features", "baseline", "Initial category features v1.0")
    
    print("\n" + "="*60)
    print("Feature Computation Complete!")
    print("="*60)
    print("\nNext steps:")
    print("1. Run time_travel_queries.py to see version queries")
    print("2. Or use the Feature Store API to query different versions")


if __name__ == "__main__":
    main()


