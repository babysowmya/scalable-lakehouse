from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


def _add_bronze_metadata(df: DataFrame, source_file_col_present: bool) -> DataFrame:
    df = df.withColumn("ingestion_timestamp", F.current_timestamp())
    if not source_file_col_present:
        df = df.withColumn("source_file_path", F.input_file_name())
    df = df.withColumn("ingestion_date", F.to_date("ingestion_timestamp"))
    return df


def ingest_taxi_to_bronze(spark: SparkSession, source_path: str, target_delta_path: str) -> DataFrame:
    raw = spark.read.parquet(source_path)
    bronze = _add_bronze_metadata(raw, source_file_col_present=False)
    (bronze.write.format("delta").mode("append")
        .option("mergeSchema", "true").partitionBy("ingestion_date")
        .save(target_delta_path))
    return bronze


def ingest_food_to_bronze(spark: SparkSession, source_path: str, target_delta_path: str) -> DataFrame:
    if source_path.endswith(".jsonl") or source_path.endswith(".json"):
        raw = spark.read.json(source_path)
    else:
        raw = spark.read.option("header", "true").option("inferSchema", "true").csv(source_path)
    bronze = _add_bronze_metadata(raw, source_file_col_present=False)
    (bronze.write.format("delta").mode("append")
        .option("mergeSchema", "true").partitionBy("ingestion_date")
        .save(target_delta_path))
    return bronze