import os
from utils import get_spark
from ingestion import ingest_taxi_to_bronze, ingest_food_to_bronze
from transformation import clean_taxi_bronze, clean_food_bronze, merge_bronze_to_silver
from aggregation import build_taxi_gold, build_food_gold, optimize_and_zorder

DATA_ROOT = os.environ.get("DATA_ROOT", "/opt/spark/data")
PATHS = {
    "taxi_raw": f"{DATA_ROOT}/raw/taxi", "food_raw": f"{DATA_ROOT}/raw/food",
    "taxi_bronze": f"{DATA_ROOT}/bronze/taxi", "food_bronze": f"{DATA_ROOT}/bronze/food",
    "taxi_silver": f"{DATA_ROOT}/silver/taxi", "food_silver": f"{DATA_ROOT}/silver/food",
    "taxi_gold": f"{DATA_ROOT}/gold/taxi_by_borough_hour", "food_gold": f"{DATA_ROOT}/gold/food_by_category",
}


def run_pipeline():
    spark = get_spark("lakehouse-pipeline")
    print("== Bronze ==")
    taxi_bronze_df = ingest_taxi_to_bronze(spark, PATHS["taxi_raw"], PATHS["taxi_bronze"])
    food_bronze_df = ingest_food_to_bronze(spark, PATHS["food_raw"], PATHS["food_bronze"])

    print("== Silver ==")
    merge_bronze_to_silver(spark, clean_taxi_bronze(taxi_bronze_df), PATHS["taxi_silver"], "trip_id")
    merge_bronze_to_silver(spark, clean_food_bronze(food_bronze_df), PATHS["food_silver"], "product_code")

    print("== Gold ==")
    build_taxi_gold(spark, PATHS["taxi_silver"], PATHS["taxi_gold"])
    build_food_gold(spark, PATHS["food_silver"], PATHS["food_gold"])

    print("== Optimize ==")
    optimize_and_zorder(spark, PATHS["taxi_silver"], ["pickup_borough", "pickup_datetime"])
    optimize_and_zorder(spark, PATHS["food_silver"], ["category"])
    optimize_and_zorder(spark, PATHS["taxi_gold"], ["pickup_borough"])
    optimize_and_zorder(spark, PATHS["food_gold"], ["category"])

    print("== Done ==")
    spark.stop()


if __name__ == "__main__":
    run_pipeline()