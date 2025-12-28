"""
Example usage of Feature Store and Data Versioning with Delta Lake
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
from feature_store import FeatureStore
from data_versioning import DataVersioning
from datetime import datetime
import random


def create_spark_session():
    """Create and configure Spark session with Delta Lake support."""
    spark = SparkSession.builder \
        .appName("FeatureStoreExample") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.warehouse.dir", "spark-warehouse") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def create_sample_data(spark):
    """Create sample feature data."""
    # User features
    user_data = []
    for i in range(1, 101):
        user_data.append({
            "user_id": f"user_{i}",
            "age": random.randint(18, 65),
            "city": random.choice(["NYC", "SF", "LA", "Chicago", "Boston"]),
            "signup_date": datetime(2023, 1, 1).strftime("%Y-%m-%d"),
            "is_premium": random.choice([True, False])
        })
    
    user_df = spark.createDataFrame(user_data)
    
    # Transaction features
    transaction_data = []
    for i in range(1, 501):
        transaction_data.append({
            "transaction_id": f"txn_{i}",
            "user_id": f"user_{random.randint(1, 100)}",
            "amount": round(random.uniform(10.0, 1000.0), 2),
            "category": random.choice(["food", "shopping", "travel", "entertainment"]),
            "transaction_date": datetime(2024, 1, 1).strftime("%Y-%m-%d")
        })
    
    transaction_df = spark.createDataFrame(transaction_data)
    
    # Product features
    product_data = []
    for i in range(1, 51):
        product_data.append({
            "product_id": f"prod_{i}",
            "category": random.choice(["electronics", "clothing", "books", "home"]),
            "price": round(random.uniform(5.0, 500.0), 2),
            "rating": round(random.uniform(3.0, 5.0), 1)
        })
    
    product_df = spark.createDataFrame(product_data)
    
    return user_df, transaction_df, product_df


def main():
    """Main example demonstrating Feature Store and Data Versioning."""
    print("=" * 60)
    print("Feature Store and Data Versioning Example")
    print("=" * 60)
    
    # Initialize Spark
    spark = create_spark_session()
    
    # Initialize Feature Store
    feature_store = FeatureStore(spark, base_path="delta/feature_store")
    
    # Initialize Data Versioning
    versioning = DataVersioning(spark, base_path="delta/feature_store")
    
    print("\n1. Creating Feature Groups")
    print("-" * 60)
    
    # Define schemas
    user_schema = StructType([
        StructField("user_id", StringType(), False),
        StructField("age", IntegerType(), True),
        StructField("city", StringType(), True),
        StructField("signup_date", StringType(), True),
        StructField("is_premium", StringType(), True)
    ])
    
    transaction_schema = StructType([
        StructField("transaction_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("amount", DoubleType(), True),
        StructField("category", StringType(), True),
        StructField("transaction_date", StringType(), True)
    ])
    
    product_schema = StructType([
        StructField("product_id", StringType(), False),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("rating", DoubleType(), True)
    ])
    
    # Create feature groups
    try:
        feature_store.create_feature_group(
            "user_features",
            user_schema,
            description="User demographic and profile features",
            partition_cols=["city"]
        )
        
        feature_store.create_feature_group(
            "transaction_features",
            transaction_schema,
            description="Transaction history features",
            partition_cols=["category"]
        )
        
        feature_store.create_feature_group(
            "product_features",
            product_schema,
            description="Product catalog features"
        )
    except ValueError as e:
        print(f"Note: {e}")
    
    print("\n2. Writing Features")
    print("-" * 60)
    
    # Create sample data
    user_df, transaction_df, product_df = create_sample_data(spark)
    
    # Write features with version tags
    feature_store.write_features("user_features", user_df, mode="append", version="v1.0")
    feature_store.write_features("transaction_features", transaction_df, mode="append", version="v1.0")
    feature_store.write_features("product_features", product_df, mode="append", version="v1.0")
    
    print("\n3. Reading Features")
    print("-" * 60)
    
    # Read all features
    users = feature_store.read_features("user_features")
    print(f"User features count: {users.count()}")
    users.show(5)
    
    # Read with filters
    nyc_users = feature_store.read_features(
        "user_features",
        filters={"city": "NYC"}
    )
    print(f"\nNYC users count: {nyc_users.count()}")
    
    # Read specific version
    users_v1 = feature_store.read_features("user_features", version="v1.0")
    print(f"\nUsers at version v1.0: {users_v1.count()}")
    
    print("\n4. Data Versioning - Creating Snapshots")
    print("-" * 60)
    
    # Create snapshots
    versioning.create_snapshot("user_features", "baseline", "Initial user features")
    versioning.create_snapshot("transaction_features", "baseline", "Initial transaction features")
    
    print("\n5. Writing Updated Features (v2.0)")
    print("-" * 60)
    
    # Create updated data
    new_users = spark.createDataFrame([{
        "user_id": "user_101",
        "age": 30,
        "city": "NYC",
        "signup_date": datetime.now().strftime("%Y-%m-%d"),
        "is_premium": "true"
    }])
    
    feature_store.write_features("user_features", new_users, mode="append", version="v2.0")
    
    # Create snapshot after update
    versioning.create_snapshot("user_features", "after_update", "After adding new users")
    
    print("\n6. Version History")
    print("-" * 60)
    
    history = versioning.get_table_history("user_features", limit=10)
    print("Version history:")
    history.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
    
    print("\n7. Reading at Specific Versions")
    print("-" * 60)
    
    # Read at version 0 (baseline)
    baseline_users = versioning.read_table_at_version("user_features", tag="baseline")
    print(f"Baseline users count: {baseline_users.count()}")
    
    # Read at version 1 (after update)
    updated_users = versioning.read_table_at_version("user_features", tag="after_update")
    print(f"Updated users count: {updated_users.count()}")
    
    print("\n8. Version Comparison")
    print("-" * 60)
    
    comparison = versioning.compare_versions(
        "user_features",
        tag1="baseline",
        tag2="after_update"
    )
    
    print("Version Comparison:")
    for key, value in comparison.items():
        print(f"  {key}: {value}")
    
    print("\n9. Feature View Creation")
    print("-" * 60)
    
    # Create a feature view joining user and transaction features
    feature_view = feature_store.create_feature_view(
        view_name="user_transaction_view",
        feature_groups=["user_features", "transaction_features"],
        join_keys={
            "user_features": "user_id",
            "transaction_features": "user_id"
        },
        select_columns=["user_features.user_id", "user_features.age", 
                       "user_features.city", "transaction_features.amount",
                       "transaction_features.category"]
    )
    
    print("Feature view sample:")
    feature_view.show(5)
    print(f"Total rows in feature view: {feature_view.count()}")
    
    print("\n10. Listing Feature Groups and Tags")
    print("-" * 60)
    
    feature_groups = feature_store.list_feature_groups()
    print(f"Available feature groups: {feature_groups}")
    
    tags = versioning.list_tags("user_features")
    print("\nTags for user_features:")
    tags.show()
    
    print("\n11. Feature Group Information")
    print("-" * 60)
    
    info = feature_store.get_feature_group_info("user_features")
    if info:
        print(f"Feature Group: {info['feature_group']}")
        print(f"Description: {info['description']}")
        print(f"Version: {info['version']}")
        print(f"Created: {info['created_at']}")
    
    print("\n12. Table Statistics")
    print("-" * 60)
    
    stats = versioning.get_table_statistics("user_features")
    print(f"Row count: {stats['row_count']}")
    print(f"Column count: {stats['column_count']}")
    print(f"Columns: {stats['columns']}")
    
    print("\n" + "=" * 60)
    print("Example completed successfully!")
    print("=" * 60)


if __name__ == "__main__":
    main()


