from transformation import merge_bronze_to_silver


def test_merge_updates_existing_and_inserts_new(spark, tmp_delta_path):
    existing = spark.createDataFrame(
        [("P1", "Old Cereal Name", 5.0), ("P2", "Chocolate Bar", 20.0)],
        ["product_code", "product_name", "sugars_100g"])
    existing.write.format("delta").save(tmp_delta_path)

    incoming = spark.createDataFrame(
        [("P1", "New Cereal Name", 4.0), ("P3", "Granola Bar", 12.0)],
        ["product_code", "product_name", "sugars_100g"])
    merge_bronze_to_silver(spark, incoming, tmp_delta_path, key_col="product_code")

    result = spark.read.format("delta").load(tmp_delta_path)
    rows = {r["product_code"]: r for r in result.collect()}
    assert result.count() == 3
    assert rows["P1"]["product_name"] == "New Cereal Name"
    assert rows["P2"]["product_name"] == "Chocolate Bar"
    assert rows["P3"]["product_name"] == "Granola Bar"


def test_merge_is_idempotent(spark, tmp_delta_path):
    batch = spark.createDataFrame([("P1", "Cereal", 5.0)], ["product_code", "product_name", "sugars_100g"])
    merge_bronze_to_silver(spark, batch, tmp_delta_path, key_col="product_code")
    merge_bronze_to_silver(spark, batch, tmp_delta_path, key_col="product_code")
    assert spark.read.format("delta").load(tmp_delta_path).count() == 1