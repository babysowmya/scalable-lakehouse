from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from typing import List

def build_taxi_gold(spark: SparkSession, silver_taxi_path: str, gold_taxi_path: str) -> None:
    df = spark.read.format("delta").load(silver_taxi_path)
    gold = (df.withColumn("pickup_hour", F.hour("pickup_datetime"))
        .withColumn("trip_duration_min",
            (F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")) / 60.0)
        .groupBy("pickup_borough", "pickup_hour")
        .agg(F.count("*").alias("total_trips"),
             F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
             F.round(F.avg("trip_duration_min"), 2).alias("avg_trip_duration_min"))
        .orderBy("pickup_borough", "pickup_hour"))
    gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_taxi_path)


def build_food_gold(spark: SparkSession, silver_food_path: str, gold_food_path: str) -> None:
    df = spark.read.format("delta").load(silver_food_path)
    by_category = (df.groupBy("category")
        .agg(F.round(F.avg("nutrition_score"), 2).alias("avg_nutrition_score"),
             F.round(F.avg("sugars_100g"), 2).alias("avg_sugars_100g"),
             F.count("*").alias("product_count")))
    top10_sugar = by_category.orderBy(F.col("avg_sugars_100g").desc()).limit(10)
    gold = by_category.withColumn("is_top10_sugar",
        F.col("category").isin([r["category"] for r in top10_sugar.collect()]))
    gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_food_path)


def optimize_and_zorder(spark: SparkSession, table_path: str, zorder_cols: List[str]) -> None:
    cols = ", ".join(zorder_cols)
    spark.sql(f"OPTIMIZE delta.`{table_path}` ZORDER BY ({cols})")