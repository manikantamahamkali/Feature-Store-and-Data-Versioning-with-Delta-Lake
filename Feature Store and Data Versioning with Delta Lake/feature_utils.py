"""
Feature Engineering Utilities
Helper functions for common feature engineering tasks
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, count, avg, sum as spark_sum, max as spark_max, min as spark_min
from pyspark.sql.window import Window
from typing import List, Optional


def add_aggregated_features(
    df: DataFrame,
    group_by_cols: List[str],
    agg_cols: List[str],
    agg_functions: Optional[List[str]] = None
):
    """
    Add aggregated features to a DataFrame.
    
    Args:
        df: Input DataFrame
        group_by_cols: Columns to group by
        agg_cols: Columns to aggregate
        agg_functions: List of aggregation functions (default: ['count', 'avg', 'sum', 'max', 'min'])
    
    Returns:
        DataFrame with aggregated features
    """
    if agg_functions is None:
        agg_functions = ['count', 'avg', 'sum', 'max', 'min']
    
    agg_exprs = []
    for col_name in agg_cols:
        for func in agg_functions:
            if func == 'count':
                agg_exprs.append(count(col(col_name)).alias(f"{col_name}_{func}"))
            elif func == 'avg':
                agg_exprs.append(avg(col(col_name)).alias(f"{col_name}_{func}"))
            elif func == 'sum':
                agg_exprs.append(spark_sum(col(col_name)).alias(f"{col_name}_{func}"))
            elif func == 'max':
                agg_exprs.append(spark_max(col(col_name)).alias(f"{col_name}_{func}"))
            elif func == 'min':
                agg_exprs.append(spark_min(col(col_name)).alias(f"{col_name}_{func}"))
    
    aggregated = df.groupBy(*group_by_cols).agg(*agg_exprs)
    
    return df.join(aggregated, on=group_by_cols, how="left")


def add_window_features(
    df: DataFrame,
    partition_cols: List[str],
    order_col: str,
    window_cols: List[str],
    window_functions: Optional[List[str]] = None
):
    """
    Add window-based features (e.g., rolling averages, lag features).
    
    Args:
        df: Input DataFrame
        partition_cols: Columns to partition window by
        order_col: Column to order window by
        window_cols: Columns to apply window functions to
        window_functions: List of window functions (default: ['lag', 'lead', 'avg'])
    
    Returns:
        DataFrame with window features
    """
    if window_functions is None:
        window_functions = ['lag', 'lead', 'avg']
    
    window_spec = Window.partitionBy(*partition_cols).orderBy(order_col)
    
    result_df = df
    
    for col_name in window_cols:
        for func in window_functions:
            if func == 'lag':
                result_df = result_df.withColumn(
                    f"{col_name}_lag_1",
                    col(col_name).lag(1).over(window_spec)
                )
            elif func == 'lead':
                result_df = result_df.withColumn(
                    f"{col_name}_lead_1",
                    col(col_name).lead(1).over(window_spec)
                )
            elif func == 'avg':
                result_df = result_df.withColumn(
                    f"{col_name}_rolling_avg",
                    avg(col(col_name)).over(window_spec.rowsBetween(-2, 0))
                )
    
    return result_df


def add_time_based_features(df: DataFrame, timestamp_col: str):
    """
    Extract time-based features from a timestamp column.
    
    Args:
        df: Input DataFrame
        timestamp_col: Name of timestamp column
    
    Returns:
        DataFrame with time-based features
    """
    from pyspark.sql.functions import (
        year, month, dayofmonth, dayofweek, hour, 
        quarter, weekofyear, dayofyear
    )
    
    result_df = df.withColumn(f"{timestamp_col}_year", year(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_month", month(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_day", dayofmonth(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_dayofweek", dayofweek(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_hour", hour(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_quarter", quarter(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_weekofyear", weekofyear(col(timestamp_col)))
    result_df = result_df.withColumn(f"{timestamp_col}_dayofyear", dayofyear(col(timestamp_col)))
    
    return result_df


def add_categorical_encoding(
    df: DataFrame,
    categorical_cols: List[str],
    encoding_type: str = "one_hot"
):
    """
    Encode categorical columns.
    
    Args:
        df: Input DataFrame
        categorical_cols: List of categorical column names
        encoding_type: Type of encoding ('one_hot' or 'label')
    
    Returns:
        DataFrame with encoded features
    """
    from pyspark.ml.feature import StringIndexer, OneHotEncoder
    
    result_df = df
    
    if encoding_type == "one_hot":
        indexers = []
        encoders = []
        
        for col_name in categorical_cols:
            indexer = StringIndexer(
                inputCol=col_name,
                outputCol=f"{col_name}_indexed"
            )
            encoder = OneHotEncoder(
                inputCol=f"{col_name}_indexed",
                outputCol=f"{col_name}_encoded"
            )
            indexers.append(indexer)
            encoders.append(encoder)
        
        # Fit and transform
        for indexer, encoder in zip(indexers, encoders):
            indexer_model = indexer.fit(result_df)
            result_df = indexer_model.transform(result_df)
            result_df = encoder.fit(result_df).transform(result_df)
            result_df = result_df.drop(f"{col_name}_indexed")
    
    elif encoding_type == "label":
        for col_name in categorical_cols:
            indexer = StringIndexer(
                inputCol=col_name,
                outputCol=f"{col_name}_encoded"
            )
            indexer_model = indexer.fit(result_df)
            result_df = indexer_model.transform(result_df)
    
    return result_df


def add_missing_value_features(df: DataFrame, numeric_cols: List[str]):
    """
    Add features indicating missing values and fill them.
    
    Args:
        df: Input DataFrame
        numeric_cols: List of numeric column names
    
    Returns:
        DataFrame with missing value indicators and filled values
    """
    result_df = df
    
    for col_name in numeric_cols:
        # Add missing indicator
        result_df = result_df.withColumn(
            f"{col_name}_is_missing",
            when(col(col_name).isNull(), 1).otherwise(0)
        )
        
        # Fill missing values with median (or mean)
        from pyspark.sql.functions import median
        median_value = result_df.select(median(col(col_name))).collect()[0][0]
        
        if median_value is not None:
            result_df = result_df.fillna({col_name: median_value})
    
    return result_df


def add_interaction_features(
    df: DataFrame,
    col_pairs: List[tuple],
    operation: str = "multiply"
):
    """
    Create interaction features between columns.
    
    Args:
        df: Input DataFrame
        col_pairs: List of tuples (col1, col2) to create interactions for
        operation: Operation type ('multiply', 'add', 'subtract', 'divide')
    
    Returns:
        DataFrame with interaction features
    """
    result_df = df
    
    for col1, col2 in col_pairs:
        if operation == "multiply":
            result_df = result_df.withColumn(
                f"{col1}_x_{col2}",
                col(col1) * col(col2)
            )
        elif operation == "add":
            result_df = result_df.withColumn(
                f"{col1}_plus_{col2}",
                col(col1) + col(col2)
            )
        elif operation == "subtract":
            result_df = result_df.withColumn(
                f"{col1}_minus_{col2}",
                col(col1) - col(col2)
            )
        elif operation == "divide":
            result_df = result_df.withColumn(
                f"{col1}_div_{col2}",
                col(col1) / col(col2)
            )
    
    return result_df


