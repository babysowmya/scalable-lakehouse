from transformation import merge_bronze_to_silver


def test_schema_evolves_with_new_column(spark, tmp_delta_path):
    initial = spark.createDataFrame([("P1", "Cereal", 5.0)], ["product_code", "product_name", "sugars_100g"])
    merge_bronze_to_silver(spark, initial, tmp_delta_path, key_col="product_code")

    evolved = spark.createDataFrame(
        [("P2", "Granola Bar", 12.0, 3.4)],
        ["product_code", "product_name", "sugars_100g", "carbon_footprint"])
    merge_bronze_to_silver(spark, evolved, tmp_delta_path, key_col="product_code")

    result = spark.read.format("delta").load(tmp_delta_path)
    assert "carbon_footprint" in result.columns
    assert result.count() == 2