from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
from delta.tables import DeltaTable
from utils import delta_table_exists

TAXI_SILVER_SCHEMA = StructType([
    StructField("trip_id", StringType(), False),
    StructField("pickup_datetime", TimestampType(), True),
    StructField("dropoff_datetime", TimestampType(), True),
    StructField("pickup_borough", StringType(), True),
    StructField("passenger_count", IntegerType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
])

FOOD_SILVER_SCHEMA = StructType([
    StructField("product_code", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("sugars_100g", DoubleType(), True),
    StructField("nutrition_score", DoubleType(), True),
    StructField("last_modified", TimestampType(), True),
])


def _dedupe_latest(df: DataFrame, key_col: str, order_col: str) -> DataFrame:
    w = Window.partitionBy(key_col).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def clean_taxi_bronze(bronze_df: DataFrame) -> DataFrame:
    df = (bronze_df
        .withColumn("trip_id", F.col("trip_id").cast(StringType()))
        .withColumn("pickup_datetime", F.col("pickup_datetime").cast(TimestampType()))
        .withColumn("dropoff_datetime", F.col("dropoff_datetime").cast(TimestampType()))
        .withColumn("pickup_borough", F.col("pickup_borough").cast(StringType()))
        .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
        .withColumn("trip_distance", F.col("trip_distance").cast(DoubleType()))
        .withColumn("fare_amount", F.col("fare_amount").cast(DoubleType()))
        .withColumn("total_amount", F.col("total_amount").cast(DoubleType())))
    df = df.filter(F.col("trip_id").isNotNull())
    df = df.fillna({"passenger_count": 1})
    df = _dedupe_latest(df, "trip_id", "pickup_datetime")
    keep = [f.name for f in TAXI_SILVER_SCHEMA.fields]
    return df.select(keep + [c for c in df.columns if c not in keep])


def clean_food_bronze(bronze_df: DataFrame) -> DataFrame:
    df = (bronze_df
        .withColumn("product_code", F.col("product_code").cast(StringType()))
        .withColumn("product_name", F.col("product_name").cast(StringType()))
        .withColumn("category", F.col("category").cast(StringType()))
        .withColumn("sugars_100g", F.col("sugars_100g").cast(DoubleType()))
        .withColumn("nutrition_score", F.col("nutrition_score").cast(DoubleType()))
        .withColumn("last_modified", F.col("last_modified").cast(TimestampType())))
    df = df.filter(F.col("product_code").isNotNull())
    df = df.fillna({"category": "unknown"})
    df = _dedupe_latest(df, "product_code", "last_modified")
    keep = [f.name for f in FOOD_SILVER_SCHEMA.fields]
    return df.select(keep + [c for c in df.columns if c not in keep])


def merge_bronze_to_silver(spark: SparkSession, source_df: DataFrame, silver_table_path: str, key_col: str) -> None:
    merge_condition = f"target.{key_col} = source.{key_col}"
    if delta_table_exists(silver_table_path):
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        silver_table = DeltaTable.forPath(spark, silver_table_path)
        (silver_table.alias("target")
            .merge(source_df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        (source_df.write.format("delta").mode("overwrite")
            .option("mergeSchema", "true").save(silver_table_path))