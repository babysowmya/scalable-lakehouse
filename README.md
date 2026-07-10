# Scalable Lakehouse — NYC Taxi & OpenFoodFacts

A medallion-architecture (Bronze → Silver → Gold) data lakehouse built with
Apache Spark and Delta Lake, running on a Dockerized Spark cluster.

Every command below has been tested and verified working end-to-end.

## Project Structure

```
scalable-lakehouse/
├── docker-compose.yml       # Spark master + worker cluster
├── Dockerfile                # apache/spark base + delta-spark + pytest
├── submission.yml            # setup / run / test contract for grading
├── data/                     # local data lake (bronze/silver/gold land here)
│   └── raw/                   # put source data here (taxi/, food/)
├── src/
│   ├── utils.py                # SparkSession w/ Delta configured
│   ├── ingestion.py             # Bronze: raw -> Delta, partitioned by ingestion_date
│   ├── transformation.py        # Silver: clean, dedupe, MERGE upsert, schema evolut
│   ├── aggregation.py            # Gold: aggregates, OPTIMIZE + ZORDER
│   └── main.py                   # orchestrates Bronze -> Silver -> Gold -> Optimize
├── tests/
│   ├── conftest.py              # local Spark fixture for tests
│   ├── test_upsert.py           # MERGE correctness + idempotency tests
│   └── test_schema_evolution.py # proves new columns don't break the pipeline
└── scripts/
    └── generate_sample_data.py  # generates small mock taxi/food datasets
```

## Prerequisites

- **Docker Desktop** (with WSL2 backend on Windows), running
- **Python 3.11** on your host machine, used only to generate sample data
  (PySpark 3.5.0 does not support Python 3.12+)
- **Java 17** on your host machine (only needed if generating sample data
  locally — the Docker containers have their own Java)

## Step 1 — Generate sample data

The pipeline needs raw data in `data/raw/taxi` (Parquet) and `data/raw/food`
(CSV). For real data, download from:
- NYC Taxi: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- OpenFoodFacts: https://world.openfoodfacts.org/data

To quickly generate small mock datasets instead:

```bash
py -3.11 -m pip install pyspark==3.5.0
py -3.11 scripts/generate_sample_data.py
```

Verify:
```bash
dir data\raw\taxi
dir data\raw\food
```

## Step 2 — Build and start the Spark cluster

```bash
docker-compose build
docker-compose up -d
```

Check the Spark UI at **http://localhost:9090** (mapped from container port
8080 — remapped from the default 8080/7077 to avoid conflicts with other
local services). You should see 1 worker registered under "Workers".

```bash
docker ps
```
Confirm both `spark-master` and `spark-worker` show status "Up".

## Step 3 — Run the pipeline

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.0.0 --conf spark.jars.ivy=/tmp/.ivy2 /opt/spark/src/main.py
```

This runs Bronze → Silver → Gold → Optimize. On success you'll see:
```
== Bronze ==
== Silver ==
== Gold ==
== Optimize ==
== Done ==
```

The `--packages` flag downloads the Delta Lake jar from Maven Central on
first run (cached afterward). The `--conf spark.jars.ivy=/tmp/.ivy2`
redirects Spark's dependency cache to a writable location inside the
container.

## Step 4 — Verify the output

```bash
dir data\bronze\taxi     # should show ingestion_date=YYYY-MM-DD/ and _delta_log/
dir data\silver\taxi     # should show _delta_log/ + parquet files
dir data\gold\taxi_by_borough_hour
```

## Step 5 — Verify idempotency

Run the exact same command from Step 3 again. Then check row counts didn't
double:

```bash
docker exec -it spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.0.0 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
```
Inside the shell:
```python
spark.read.format("delta").load("/opt/spark/data/silver/taxi").count()
spark.read.format("delta").load("/opt/spark/data/silver/food").count()
exit()
```
Counts should match your original sample data size (e.g. 2000 / 1000),
not double — proving MERGE updated rather than duplicated rows.

## Step 6 — Run the test suite

```bash
docker exec spark-master bash -c "export PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip && python3 -m pytest /opt/spark/tests/ -v"
```

Should show:
```
test_schema_evolves_with_new_column PASSED
test_merge_updates_existing_and_inserts_new PASSED
test_merge_is_idempotent PASSED
```

## Requirements Checklist

| # | Requirement | Where it's satisfied |
|---|---|---|
| 1 | Bronze ingestion, Delta format | `src/ingestion.py` |
| 2 | Bronze partitioning | `partitionBy("ingestion_date")` in `ingestion.py` |
| 3 | Type casting, schema enforcement | `TAXI_SILVER_SCHEMA`, `FOOD_SILVER_SCHEMA`, `clean_*` in `transformation.py` |
| 4 | Silver deduplication | `_dedupe_latest()` (window function) in `transformation.py` |
| 5 | MERGE upsert | `merge_bronze_to_silver()` in `transformation.py` |
| 6 | Schema evolution | `mergeSchema` / `autoMerge.enabled` in `merge_bronze_to_silver()`; tested in `tests/test_schema_evolution.py` |
| 7 | Gold aggregation tables | `build_taxi_gold()`, `build_food_gold()` in `aggregation.py` |
| 8 | OPTIMIZE + ZORDER | `optimize_and_zorder()` in `aggregation.py`, called from `main.py` |
| 9 | Idempotency | MERGE semantics; verified via run-twice row-count check |
| 10 | Automated tests | `tests/test_upsert.py`, `tests/test_schema_evolution.py` |
| 11 | Docker containerization | `docker-compose.yml`, `Dockerfile` |
| 12 | `submission.yml` | root of repo |

## Author
Sunkara Sowmya