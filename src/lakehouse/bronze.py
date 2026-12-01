"""Bronze layer ingestion: raw immutable Delta tables with audit metadata."""

from __future__ import annotations

from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def ingest_bronze_table(
    spark: SparkSession,
    landing_path: str | Path,
    bronze_path: str | Path,
    source_format: str,
    batch_date: str,
    batch_id: str,
) -> DataFrame:
    """Ingest raw landing files into an idempotent, partitioned Bronze Delta table.

    Uses `replaceWhere` scoped to `_load_date = batch_date` so re-running the same
    batch date never creates duplicate raw records in Bronze.
    """
    landing = Path(landing_path)
    if not landing.exists():
        raise FileNotFoundError(f"Landing path does not exist: {landing}")

    raw_df = (
        spark.read.format(source_format)
        .option("inferSchema", "true")
        .load(str(landing))
    )

    bronze_df = (
        raw_df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_load_date", F.lit(batch_date))
    )

    target = Path(bronze_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_load_date")
        .option("replaceWhere", f"_load_date = '{batch_date}'")
        .option("mergeSchema", "true")
        .save(str(target))
    )
    return bronze_df


def build_autoloader_options(
    schema_location: str,
    source_format: str = "json",
) -> Dict[str, str]:
    """Return production Databricks Auto Loader (`cloudFiles`) options.

    Designed for `trigger(availableNow=True)` incremental batch execution on AWS S3.
    """
    return {
        "cloudFiles.format": source_format,
        "cloudFiles.schemaLocation": schema_location,
        "cloudFiles.schemaEvolutionMode": "addNewColumns",
        "cloudFiles.inferColumnTypes": "true",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
    }
