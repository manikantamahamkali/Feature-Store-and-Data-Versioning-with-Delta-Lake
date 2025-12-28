"""
Feature Store Implementation with Delta Lake
Provides feature storage, versioning, and retrieval capabilities
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, when
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from delta.tables import DeltaTable
import json
from datetime import datetime
from typing import Dict, List, Optional, Any
import os


class FeatureStore:
    """
    Feature Store implementation using Delta Lake for versioning and ACID transactions.
    """
    
    def __init__(self, spark: SparkSession, base_path: str = "delta/feature_store"):
        """
        Initialize the Feature Store.
        
        Args:
            spark: SparkSession instance
            base_path: Base path for storing Delta tables
        """
        self.spark = spark
        self.base_path = base_path
        self.metadata_path = os.path.join(base_path, "_metadata")
        
        # Initialize metadata table if it doesn't exist
        self._initialize_metadata_table()
    
    def _initialize_metadata_table(self):
        """Initialize the metadata table to track feature groups."""
        metadata_schema = StructType([
            StructField("feature_group", StringType(), False),
            StructField("description", StringType(), True),
            StructField("schema", StringType(), True),
            StructField("created_at", TimestampType(), False),
            StructField("updated_at", TimestampType(), False),
            StructField("version", StringType(), False)
        ])
        
        metadata_path = os.path.join(self.metadata_path, "feature_groups")
        
        if not os.path.exists(metadata_path):
            empty_df = self.spark.createDataFrame([], metadata_schema)
            empty_df.write.format("delta").mode("overwrite").save(metadata_path)
    
    def create_feature_group(
        self,
        feature_group_name: str,
        schema: StructType,
        description: Optional[str] = None,
        partition_cols: Optional[List[str]] = None
    ):
        """
        Create a new feature group (Delta table).
        
        Args:
            feature_group_name: Name of the feature group
            schema: Spark schema for the feature group
            description: Optional description
            partition_cols: Optional list of partition columns
        """
        feature_path = os.path.join(self.base_path, feature_group_name)
        
        # Check if feature group already exists
        if DeltaTable.isDeltaTable(self.spark, feature_path):
            raise ValueError(f"Feature group '{feature_group_name}' already exists")
        
        # Create empty DataFrame with schema
        empty_df = self.spark.createDataFrame([], schema)
        
        # Add metadata columns
        empty_df = empty_df.withColumn("_ingestion_timestamp", current_timestamp())
        empty_df = empty_df.withColumn("_version", lit("v1.0"))
        
        # Write as Delta table
        writer = empty_df.write.format("delta")
        
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        
        writer.mode("overwrite").save(feature_path)
        
        # Register in metadata
        self._register_feature_group(
            feature_group_name=feature_group_name,
            description=description,
            schema=schema.json(),
            version="v1.0"
        )
        
        print(f"Feature group '{feature_group_name}' created successfully")
    
    def _register_feature_group(
        self,
        feature_group_name: str,
        description: Optional[str],
        schema: str,
        version: str
    ):
        """Register feature group in metadata table."""
        metadata_path = os.path.join(self.metadata_path, "feature_groups")
        metadata_table = DeltaTable.forPath(self.spark, metadata_path)
        
        new_metadata = self.spark.createDataFrame([{
            "feature_group": feature_group_name,
            "description": description or "",
            "schema": schema,
            "created_at": datetime.now(),
            "updated_at": datetime.now(),
            "version": version
        }], schema=metadata_table.toDF().schema)
        
        metadata_table.alias("existing").merge(
            new_metadata.alias("new"),
            "existing.feature_group = new.feature_group"
        ).whenMatchedUpdate(set={
            "description": "new.description",
            "schema": "new.schema",
            "updated_at": "new.updated_at",
            "version": "new.version"
        }).whenNotMatchedInsertAll().execute()
    
    def write_features(
        self,
        feature_group_name: str,
        df,
        mode: str = "append",
        version: Optional[str] = None
    ):
        """
        Write features to a feature group.
        
        Args:
            feature_group_name: Name of the feature group
            df: Spark DataFrame with features
            mode: Write mode ('append', 'overwrite', 'merge')
            version: Optional version tag for this write
        """
        feature_path = os.path.join(self.base_path, feature_group_name)
        
        if not DeltaTable.isDeltaTable(self.spark, feature_path):
            raise ValueError(f"Feature group '{feature_group_name}' does not exist")
        
        # Add metadata columns if they don't exist
        if "_ingestion_timestamp" not in df.columns:
            df = df.withColumn("_ingestion_timestamp", current_timestamp())
        
        if "_version" not in df.columns:
            version_tag = version or f"v{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            df = df.withColumn("_version", lit(version_tag))
        
        if mode == "append":
            df.write.format("delta").mode("append").save(feature_path)
        elif mode == "overwrite":
            df.write.format("delta").mode("overwrite").save(feature_path)
        elif mode == "merge":
            # Merge based on primary key (assuming 'id' column exists)
            if "id" not in df.columns:
                raise ValueError("Merge mode requires an 'id' column")
            
            delta_table = DeltaTable.forPath(self.spark, feature_path)
            delta_table.alias("target").merge(
                df.alias("source"),
                "target.id = source.id"
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            raise ValueError(f"Unsupported mode: {mode}")
        
        print(f"Features written to '{feature_group_name}' in {mode} mode")
    
    def read_features(
        self,
        feature_group_name: str,
        version: Optional[str] = None,
        timestamp: Optional[str] = None,
        filters: Optional[Dict[str, Any]] = None
    ):
        """
        Read features from a feature group with optional versioning.
        
        Args:
            feature_group_name: Name of the feature group
            version: Optional version tag to read
            timestamp: Optional timestamp for time travel (format: 'YYYY-MM-DD HH:MM:SS')
            filters: Optional dictionary of column filters
            
        Returns:
            Spark DataFrame
        """
        feature_path = os.path.join(self.base_path, feature_group_name)
        
        if not DeltaTable.isDeltaTable(self.spark, feature_path):
            raise ValueError(f"Feature group '{feature_group_name}' does not exist")
        
        # Read with time travel if timestamp is provided
        if timestamp:
            df = self.spark.read.format("delta").option("timestampAsOf", timestamp).load(feature_path)
        elif version:
            # Find the latest timestamp for this version
            all_versions = self.spark.read.format("delta").option("versionAsOf", 0).load(feature_path)
            # This is a simplified approach - in production, you'd maintain a version mapping
            df = self.spark.read.format("delta").load(feature_path)
            df = df.filter(col("_version") == version)
        else:
            df = self.spark.read.format("delta").load(feature_path)
        
        # Apply filters if provided
        if filters:
            for column, value in filters.items():
                if isinstance(value, list):
                    df = df.filter(col(column).isin(value))
                else:
                    df = df.filter(col(column) == value)
        
        return df
    
    def get_feature_history(
        self,
        feature_group_name: str,
        feature_id: Optional[str] = None
    ):
        """
        Get version history for features using Delta Lake history.
        
        Args:
            feature_group_name: Name of the feature group
            feature_id: Optional specific feature ID to track
            
        Returns:
            DataFrame with version history
        """
        feature_path = os.path.join(self.base_path, feature_group_name)
        
        if not DeltaTable.isDeltaTable(self.spark, feature_path):
            raise ValueError(f"Feature group '{feature_group_name}' does not exist")
        
        delta_table = DeltaTable.forPath(self.spark, feature_path)
        history_df = delta_table.history()
        
        if feature_id:
            # Get history for specific feature
            # Note: This requires reading versions and filtering
            print(f"History for feature ID: {feature_id}")
            print("Note: For specific feature history, use time travel queries")
        
        return history_df
    
    def create_feature_view(
        self,
        view_name: str,
        feature_groups: List[str],
        join_keys: Dict[str, str],
        select_columns: Optional[List[str]] = None
    ):
        """
        Create a feature view by joining multiple feature groups.
        
        Args:
            view_name: Name of the feature view
            feature_groups: List of feature group names to join
            join_keys: Dictionary mapping feature group to join key column
            select_columns: Optional list of columns to select
            
        Returns:
            Spark DataFrame representing the feature view
        """
        if len(feature_groups) < 2:
            raise ValueError("Feature view requires at least 2 feature groups")
        
        # Read first feature group
        df = self.read_features(feature_groups[0])
        first_key = join_keys.get(feature_groups[0])
        
        if not first_key:
            raise ValueError(f"Join key not specified for {feature_groups[0]}")
        
        # Join remaining feature groups
        for fg_name in feature_groups[1:]:
            fg_df = self.read_features(fg_name)
            join_key = join_keys.get(fg_name)
            
            if not join_key:
                raise ValueError(f"Join key not specified for {fg_name}")
            
            df = df.join(fg_df, df[first_key] == fg_df[join_key], "inner")
        
        # Select columns if specified
        if select_columns:
            df = df.select(*select_columns)
        
        return df
    
    def list_feature_groups(self):
        """List all available feature groups."""
        metadata_path = os.path.join(self.metadata_path, "feature_groups")
        
        if not os.path.exists(metadata_path):
            return []
        
        metadata_df = self.spark.read.format("delta").load(metadata_path)
        return [row.feature_group for row in metadata_df.select("feature_group").distinct().collect()]
    
    def get_feature_group_info(self, feature_group_name: str):
        """Get information about a feature group."""
        metadata_path = os.path.join(self.metadata_path, "feature_groups")
        metadata_df = self.spark.read.format("delta").load(metadata_path)
        
        info = metadata_df.filter(col("feature_group") == feature_group_name).collect()
        
        if not info:
            return None
        
        return {
            "feature_group": info[0].feature_group,
            "description": info[0].description,
            "schema": json.loads(info[0].schema),
            "created_at": info[0].created_at,
            "updated_at": info[0].updated_at,
            "version": info[0].version
        }


