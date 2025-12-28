"""
CSV Data Ingestion Script
Ingests raw CSV data into Delta tables with versioning
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType
from feature_store import FeatureStore
from datetime import datetime
import os


def create_spark_session():
    """Create and configure Spark session with Delta Lake support."""
    spark = SparkSession.builder \
        .appName("CSVIngestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.warehouse.dir", "spark-warehouse") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ingest_csv_to_delta(
    spark: SparkSession,
    csv_path: str,
    table_name: str,
    schema: StructType = None,
    header: bool = True,
    delimiter: str = ",",
    version: str = None
):
    """
    Ingest CSV data into a Delta table.
    
    Args:
        spark: SparkSession instance
        csv_path: Path to CSV file
        table_name: Name of the Delta table
        schema: Optional schema (if None, will infer from CSV)
        header: Whether CSV has header row
        delimiter: CSV delimiter
        version: Optional version tag
    
    Returns:
        DataFrame that was written
    """
    print(f"\n{'='*60}")
    print(f"Ingesting CSV: {csv_path}")
    print(f"Target Delta Table: {table_name}")
    print(f"{'='*60}")
    
    # Read CSV
    reader = spark.read.option("header", str(header).lower())
    
    if schema:
        reader = reader.schema(schema)
    else:
        reader = reader.option("inferSchema", "true")
    
    if delimiter != ",":
        reader = reader.option("delimiter", delimiter)
    
    df = reader.csv(csv_path)
    
    print(f"Rows read from CSV: {df.count()}")
    print(f"Schema:")
    df.printSchema()
    print("\nSample data:")
    df.show(5)
    
    # Initialize Feature Store
    feature_store = FeatureStore(spark, base_path="delta/feature_store")
    
    # Check if table exists, if not create it
    table_path = os.path.join("delta/feature_store", table_name)
    if not os.path.exists(table_path):
        print(f"\nCreating new Delta table: {table_name}")
        if schema is None:
            schema = df.schema
        
        feature_store.create_feature_group(
            feature_group_name=table_name,
            schema=schema,
            description=f"Raw data ingested from {csv_path}"
        )
    
    # Write to Delta table with versioning
    version_tag = version or f"v{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    feature_store.write_features(
        feature_group_name=table_name,
        df=df,
        mode="append",
        version=version_tag
    )
    
    print(f"\n✓ Successfully ingested data to '{table_name}' with version '{version_tag}'")
    
    return df


def main():
    """Main ingestion function."""
    spark = create_spark_session()
    
    # Define schemas for sample data
    transactions_schema = StructType([
        StructField("transaction_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("amount", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("transaction_date", StringType(), True),
        StructField("category", StringType(), True)
    ])
    
    users_schema = StructType([
        StructField("user_id", StringType(), False),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("age", IntegerType(), True),
        StructField("city", StringType(), True),
        StructField("signup_date", StringType(), True)
    ])
    
    products_schema = StructType([
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("stock", IntegerType(), True)
    ])
    
    # Ingest sample CSV files
    csv_files = {
        "raw_transactions": {
            "path": "data/raw/transactions.csv",
            "schema": transactions_schema,
            "version": "v1.0"
        },
        "raw_users": {
            "path": "data/raw/users.csv",
            "schema": users_schema,
            "version": "v1.0"
        },
        "raw_products": {
            "path": "data/raw/products.csv",
            "schema": products_schema,
            "version": "v1.0"
        }
    }
    
    for table_name, config in csv_files.items():
        csv_path = config["path"]
        if os.path.exists(csv_path):
            ingest_csv_to_delta(
                spark=spark,
                csv_path=csv_path,
                table_name=table_name,
                schema=config["schema"],
                version=config["version"]
            )
        else:
            print(f"\n⚠ Warning: CSV file not found: {csv_path}")
            print("Please create sample CSV files or update the path.")
    
    print("\n" + "="*60)
    print("CSV Ingestion Complete!")
    print("="*60)


if __name__ == "__main__":
    main()

