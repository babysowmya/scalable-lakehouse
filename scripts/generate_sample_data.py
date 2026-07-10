import os, random, datetime
from pyspark.sql import SparkSession

BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
CATEGORIES = ["cereals", "snacks", "beverages", "dairy", "frozen-foods", "bakery"]


def generate_taxi(spark, out_path, n=2000):
    rows = []
    base = datetime.datetime(2026, 1, 1)
    for i in range(n):
        pickup = base + datetime.timedelta(minutes=random.randint(0, 60 * 24 * 28))
        dropoff = pickup + datetime.timedelta(minutes=random.randint(3, 45))
        rows.append((f"T{i}", pickup.strftime("%Y-%m-%d %H:%M:%S"), dropoff.strftime("%Y-%m-%d %H:%M:%S"),
            random.choice(BOROUGHS), random.randint(1, 4), round(random.uniform(0.5, 15.0), 2),
            round(random.uniform(5.0, 60.0), 2), round(random.uniform(6.0, 75.0), 2)))
    df = spark.createDataFrame(rows, ["trip_id", "pickup_datetime", "dropoff_datetime", "pickup_borough",
        "passenger_count", "trip_distance", "fare_amount", "total_amount"])
    df.write.mode("overwrite").parquet(out_path)


def generate_food(spark, out_path, n=1000):
    rows = []
    base = datetime.datetime(2026, 1, 1)
    for i in range(n):
        mod = base + datetime.timedelta(days=random.randint(0, 60))
        rows.append((f"P{i}", f"Product {i}", random.choice(CATEGORIES), round(random.uniform(0.0, 40.0), 2),
            round(random.uniform(0.0, 100.0), 2), mod.strftime("%Y-%m-%d %H:%M:%S")))
    df = spark.createDataFrame(rows, ["product_code", "product_name", "category", "sugars_100g",
        "nutrition_score", "last_modified"])
    df.write.mode("overwrite").option("header", "true").csv(out_path)


if __name__ == "__main__":
    data_root = os.environ.get("DATA_ROOT", os.path.join(os.path.dirname(__file__), "..", "data"))
    spark = SparkSession.builder.appName("gen").master("local[2]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    generate_taxi(spark, os.path.join(data_root, "raw", "taxi"))
    generate_food(spark, os.path.join(data_root, "raw", "food"))
    spark.stop()