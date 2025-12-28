"""
Data Versioning Utilities with Delta Lake
Provides advanced versioning capabilities including snapshots, tags, and rollback
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType
from delta.tables import DeltaTable
from datetime import datetime
from typing import Optional, List, Dict
import json
import os


class DataVersioning:
    """
    Advanced data versioning utilities using Delta Lake's time travel and versioning features.
    """
    
    def __init__(self, spark: SparkSession, base_path: str = "delta/feature_store"):
        """
        Initialize Data Versioning.
        
        Args:
            spark: SparkSession instance
            base_path: Base path for Delta tables
        """
        self.spark = spark
        self.base_path = base_path
        self.version_tags_path = os.path.join(base_path, "_version_tags")
        self._initialize_version_tags_table()
    
    def _initialize_version_tags_table(self):
        """Initialize table to track version tags."""
        if not os.path.exists(self.version_tags_path):
            schema = StructType([
                StructField("table_name", StringType(), False),
                StructField("version", LongType(), False),
                StructField("tag_name", StringType(), False),
                StructField("description", StringType(), True),
                StructField("created_at", TimestampType(), False),
                StructField("created_by", StringType(), True)
            ])
            
            empty_df = self.spark.createDataFrame([], schema)
            empty_df.write.format("delta").mode("overwrite").save(self.version_tags_path)
    
    def create_snapshot(
        self,
        table_name: str,
        tag_name: str,
        description: Optional[str] = None
    ):
        """
        Create a tagged snapshot of a table at current version.
        
        Args:
            table_name: Name of the table/feature group
            tag_name: Tag name for this snapshot
            description: Optional description
        """
        table_path = os.path.join(self.base_path, table_name)
        
        if not DeltaTable.isDeltaTable(self.spark, table_path):
            raise ValueError(f"Table '{table_name}' does not exist")
        
        delta_table = DeltaTable.forPath(self.spark, table_path)
        history = delta_table.history(1)
        
        if history.count() == 0:
            raise ValueError(f"No history found for table '{table_name}'")
        
        current_version = history.select("version").first()[0]
        timestamp = history.select("timestamp").first()[0]
        
        # Store tag information
        tag_df = self.spark.createDataFrame([{
            "table_name": table_name,
            "version": current_version,
            "tag_name": tag_name,
            "description": description or "",
            "created_at": timestamp,
            "created_by": "system"
        }])
        
        tags_table = DeltaTable.forPath(self.spark, self.version_tags_path)
        tags_table.alias("existing").merge(
            tag_df.alias("new"),
            "existing.table_name = new.table_name AND existing.tag_name = new.tag_name"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        
        print(f"Snapshot '{tag_name}' created for table '{table_name}' at version {current_version}")
    
    def get_table_history(
        self,
        table_name: str,
        limit: int = 20
    ):
        """
        Get version history for a table.
        
        Args:
            table_name: Name of the table
            limit: Maximum number of versions to return
            
        Returns:
            DataFrame with version history
        """
        table_path = os.path.join(self.base_path, table_name)
        
        if not DeltaTable.isDeltaTable(self.spark, table_path):
            raise ValueError(f"Table '{table_name}' does not exist")
        
        delta_table = DeltaTable.forPath(self.spark, table_path)
        history = delta_table.history(limit)
        
        return history
    
    def read_table_at_version(
        self,
        table_name: str,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
        tag: Optional[str] = None
    ):
        """
        Read table at a specific version, timestamp, or tag.
        
        Args:
            table_name: Name of the table
            version: Version number
            timestamp: Timestamp string (format: 'YYYY-MM-DD HH:MM:SS')
            tag: Tag name
            
        Returns:
            Spark DataFrame
        """
        table_path = os.path.join(self.base_path, table_name)
        
        if not DeltaTable.isDeltaTable(self.spark, table_path):
            raise ValueError(f"Table '{table_name}' does not exist")
        
        reader = self.spark.read.format("delta")
        
        if tag:
            # Get version from tag
            tags_table = DeltaTable.forPath(self.spark, self.version_tags_path)
            tag_info = tags_table.toDF().filter(
                f"table_name = '{table_name}' AND tag_name = '{tag}'"
            ).collect()
            
            if not tag_info:
                raise ValueError(f"Tag '{tag}' not found for table '{table_name}'")
            
            version = tag_info[0].version
        
        if version is not None:
            return reader.option("versionAsOf", version).load(table_path)
        elif timestamp:
            return reader.option("timestampAsOf", timestamp).load(table_path)
        else:
            raise ValueError("Must provide version, timestamp, or tag")
    
    def compare_versions(
        self,
        table_name: str,
        version1: Optional[int],
        version2: Optional[int],
        tag1: Optional[str] = None,
        tag2: Optional[str] = None
    ):
        """
        Compare two versions of a table.
        
        Args:
            table_name: Name of the table
            version1: First version number (or use tag1)
            version2: Second version number (or use tag2)
            tag1: First tag name (alternative to version1)
            tag2: Second tag name (alternative to version2)
            
        Returns:
            Dictionary with comparison statistics
        """
        df1 = self.read_table_at_version(table_name, version=version1, tag=tag1)
        df2 = self.read_table_at_version(table_name, version=version2, tag=tag2)
        
        count1 = df1.count()
        count2 = df2.count()
        
        # Get schema differences
        schema1 = set(df1.columns)
        schema2 = set(df2.columns)
        
        comparison = {
            "version1": version1 or tag1,
            "version2": version2 or tag2,
            "row_count_v1": count1,
            "row_count_v2": count2,
            "row_count_diff": count2 - count1,
            "columns_v1": list(schema1),
            "columns_v2": list(schema2),
            "added_columns": list(schema2 - schema1),
            "removed_columns": list(schema1 - schema2),
            "common_columns": list(schema1 & schema2)
        }
        
        return comparison
    
    def rollback_to_version(
        self,
        table_name: str,
        version: Optional[int] = None,
        tag: Optional[str] = None,
        create_backup: bool = True
    ):
        """
        Rollback table to a previous version.
        
        Args:
            table_name: Name of the table
            version: Version number to rollback to
            tag: Tag name to rollback to (alternative to version)
            create_backup: Whether to create a backup before rollback
        """
        table_path = os.path.join(self.base_path, table_name)
        
        if not DeltaTable.isDeltaTable(self.spark, table_path):
            raise ValueError(f"Table '{table_name}' does not exist")
        
        # Read target version
        target_df = self.read_table_at_version(table_name, version=version, tag=tag)
        
        if create_backup:
            backup_path = f"{table_path}_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            current_df = self.spark.read.format("delta").load(table_path)
            current_df.write.format("delta").mode("overwrite").save(backup_path)
            print(f"Backup created at: {backup_path}")
        
        # Overwrite current table with target version
        target_df.write.format("delta").mode("overwrite").save(table_path)
        
        print(f"Table '{table_name}' rolled back to version {version or tag}")
    
    def list_tags(self, table_name: Optional[str] = None):
        """
        List all version tags.
        
        Args:
            table_name: Optional filter by table name
            
        Returns:
            DataFrame with tag information
        """
        tags_table = DeltaTable.forPath(self.spark, self.version_tags_path)
        df = tags_table.toDF()
        
        if table_name:
            df = df.filter(f"table_name = '{table_name}'")
        
        return df.orderBy("created_at", ascending=False)
    
    def get_table_statistics(self, table_name: str, version: Optional[int] = None):
        """
        Get statistics for a table at a specific version.
        
        Args:
            table_name: Name of the table
            version: Optional version number (defaults to latest)
            
        Returns:
            Dictionary with statistics
        """
        if version is not None:
            df = self.read_table_at_version(table_name, version=version)
        else:
            table_path = os.path.join(self.base_path, table_name)
            df = self.spark.read.format("delta").load(table_path)
        
        stats = {
            "row_count": df.count(),
            "column_count": len(df.columns),
            "columns": df.columns,
            "schema": df.schema.json()
        }
        
        # Add data types summary
        type_summary = {}
        for field in df.schema.fields:
            dtype = str(field.dataType)
            if dtype not in type_summary:
                type_summary[dtype] = []
            type_summary[dtype].append(field.name)
        
        stats["data_types"] = type_summary
        
        return stats

