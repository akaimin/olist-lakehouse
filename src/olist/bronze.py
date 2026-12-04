"""Bronze layer: Read raw files without modifying data and add metadata."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# multiLine + escape are required for order_reviews,
# which contains multi-line text and double quotes.
CSV_OPTIONS = {
    "header": "true",
    "multiLine": "true",
    "escape": '"',
    "encoding": "UTF-8",
    # Do not set inferSchema → all columns remain strings (intentionally).
}


def clean_column_names(df: DataFrame) -> DataFrame:
    """Remove BOM (\\ufeff) and whitespace from column names, then convert to lowercase."""
    return df.toDF(*[c.replace("﻿", "").strip().lower() for c in df.columns])


def read_csv_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read all CSV files in a folder as strings and add metadata columns."""
    df = spark.read.format("csv").options(**CSV_OPTIONS).load(path)
    df = df.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),  # _metadata is a hidden Spark column
        F.current_timestamp().alias("_ingested_at"),
    )
    return clean_column_names(df)


def write_bronze(df: DataFrame, table_fqn: str) -> None:
    """Overwrite the entire table (full load) to ensure consistent results on reruns."""
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_fqn)
    )