"""
Time Travel Queries Demonstration
Shows how to query historical versions of Delta tables
"""

from pyspark.sql import SparkSession
from feature_store import FeatureStore
from data_versioning import DataVersioning
from datetime import datetime, timedelta


def create_spark_session():
    """Create and configure Spark session with Delta Lake support."""
    spark = SparkSession.builder \
        .appName("TimeTravelQueries") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.warehouse.dir", "spark-warehouse") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def demonstrate_time_travel():
    """Demonstrate various time travel query patterns."""
    spark = create_spark_session()
    feature_store = FeatureStore(spark, base_path="delta/feature_store")
    versioning = DataVersioning(spark, base_path="delta/feature_store")
    
    print("\n" + "="*70)
    print("TIME TRAVEL QUERIES DEMONSTRATION")
    print("="*70)
    
    # 1. View version history
    print("\n1. VERSION HISTORY")
    print("-"*70)
    print("Getting version history for 'user_features':")
    history = versioning.get_table_history("user_features", limit=10)
    history.select("version", "timestamp", "operation", "operationParameters").show(truncate=False)
    
    if history.count() > 0:
        # Get timestamps for time travel
        timestamps = history.select("timestamp").collect()
        versions = history.select("version").collect()
        
        print(f"\nAvailable versions: {[v[0] for v in versions]}")
        print(f"Available timestamps: {[str(t[0]) for t in timestamps[:3]]}")
    
    # 2. Query by version number
    print("\n2. QUERY BY VERSION NUMBER")
    print("-"*70)
    try:
        # Query version 0 (first version)
        print("Querying user_features at version 0:")
        df_v0 = versioning.read_table_at_version("user_features", version=0)
        print(f"Row count at version 0: {df_v0.count()}")
        df_v0.show(5)
        
        # Query latest version
        latest_version = versions[-1][0] if versions else 0
        print(f"\nQuerying user_features at version {latest_version} (latest):")
        df_latest = versioning.read_table_at_version("user_features", version=latest_version)
        print(f"Row count at latest version: {df_latest.count()}")
        df_latest.show(5)
    except Exception as e:
        print(f"Note: {e}")
        print("This is expected if the table doesn't have multiple versions yet.")
    
    # 3. Query by timestamp
    print("\n3. QUERY BY TIMESTAMP")
    print("-"*70)
    if timestamps:
        # Query at a specific timestamp
        target_timestamp = timestamps[0][0]
        timestamp_str = target_timestamp.strftime("%Y-%m-%d %H:%M:%S")
        print(f"Querying user_features at timestamp: {timestamp_str}")
        
        try:
            df_timestamp = versioning.read_table_at_version(
                "user_features",
                timestamp=timestamp_str
            )
            print(f"Row count at timestamp {timestamp_str}: {df_timestamp.count()}")
            df_timestamp.show(5)
        except Exception as e:
            print(f"Note: {e}")
    
    # 4. Query by tag
    print("\n4. QUERY BY TAG")
    print("-"*70)
    try:
        tags = versioning.list_tags("user_features")
        if tags.count() > 0:
            print("Available tags:")
            tags.select("tag_name", "version", "description", "created_at").show()
            
            tag_name = tags.select("tag_name").first()[0]
            print(f"\nQuerying user_features with tag '{tag_name}':")
            df_tag = versioning.read_table_at_version("user_features", tag=tag_name)
            print(f"Row count with tag '{tag_name}': {df_tag.count()}")
            df_tag.show(5)
        else:
            print("No tags found. Create snapshots first using compute_features.py")
    except Exception as e:
        print(f"Note: {e}")
    
    # 5. Compare versions
    print("\n5. VERSION COMPARISON")
    print("-"*70)
    try:
        if versions and len(versions) > 1:
            v1 = versions[0][0]
            v2 = versions[-1][0]
            
            print(f"Comparing version {v1} vs version {v2}:")
            comparison = versioning.compare_versions(
                "user_features",
                version1=v1,
                version2=v2
            )
            
            print("\nComparison Results:")
            for key, value in comparison.items():
                print(f"  {key}: {value}")
        else:
            print("Need at least 2 versions to compare. Create more versions first.")
    except Exception as e:
        print(f"Note: {e}")
    
    # 6. Using Feature Store API with version filter
    print("\n6. USING FEATURE STORE API WITH VERSION FILTER")
    print("-"*70)
    try:
        # Read features with version filter
        df_v1 = feature_store.read_features("user_features", version="v1.0")
        print("Features at version 'v1.0':")
        print(f"Row count: {df_v1.count()}")
        df_v1.show(5)
    except Exception as e:
        print(f"Note: {e}")
    
    # 7. Direct Delta Lake time travel syntax
    print("\n7. DIRECT DELTA LAKE TIME TRAVEL SYNTAX")
    print("-"*70)
    print("You can also use Delta Lake's native time travel syntax:")
    print("\n  # By version:")
    print("  spark.read.format('delta').option('versionAsOf', 0).load('delta/feature_store/user_features')")
    print("\n  # By timestamp:")
    print("  spark.read.format('delta').option('timestampAsOf', '2024-01-01 00:00:00').load('delta/feature_store/user_features')")
    
    # Demonstrate direct syntax
    try:
        table_path = "delta/feature_store/user_features"
        df_direct = spark.read.format("delta").option("versionAsOf", 0).load(table_path)
        print(f"\nDirect query result (version 0): {df_direct.count()} rows")
    except Exception as e:
        print(f"Note: {e}")
    
    print("\n" + "="*70)
    print("TIME TRAVEL DEMONSTRATION COMPLETE")
    print("="*70)


def demonstrate_feature_evolution():
    """Show how features evolve over versions."""
    spark = create_spark_session()
    versioning = DataVersioning(spark, base_path="delta/feature_store")
    
    print("\n" + "="*70)
    print("FEATURE EVOLUTION ANALYSIS")
    print("="*70)
    
    # Get statistics for different versions
    try:
        history = versioning.get_table_history("user_features", limit=5)
        versions = [row.version for row in history.select("version").collect()]
        
        print("\nFeature statistics across versions:")
        for version in versions[:3]:  # Show first 3 versions
            stats = versioning.get_table_statistics("user_features", version=version)
            print(f"\nVersion {version}:")
            print(f"  Row count: {stats['row_count']}")
            print(f"  Column count: {stats['column_count']}")
            print(f"  Columns: {', '.join(stats['columns'][:5])}...")
    except Exception as e:
        print(f"Note: {e}")


if __name__ == "__main__":
    demonstrate_time_travel()
    demonstrate_feature_evolution()


