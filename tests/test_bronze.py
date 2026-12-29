from medallion import bronze
from conftest import DATA


def test_bronze_keeps_raw_payload_and_metadata(spark):
    df = bronze.read_raw_json(spark, str(DATA / "dirty/alerts_dirty.json"), True, "b1")
    assert df.count() == 14
    assert set(df.columns) == {"raw_payload", "batch_id", "source_file", "ingestion_time"}
    # bad values are kept as received, not fixed
    assert df.filter(df.raw_payload.contains("not-a-time")).count() == 1


def test_append_batch_is_idempotent(spark):
    bronze.ensure_schemas(spark)
    spark.sql("DROP TABLE IF EXISTS bronze.t_idem")
    df = bronze.read_raw_json(spark, str(DATA / "dirty/alerts_dirty.json"), True, "same")
    assert bronze.append_batch(spark, df, "bronze.t_idem") == 14
    assert bronze.append_batch(spark, df, "bronze.t_idem") == 0
    assert spark.table("bronze.t_idem").count() == 14


def test_new_batch_id_appends(spark):
    bronze.ensure_schemas(spark)
    spark.sql("DROP TABLE IF EXISTS bronze.t_two")
    a = bronze.read_raw_json(spark, str(DATA / "dirty/alerts_dirty.json"), True, "one")
    b = bronze.read_raw_json(spark, str(DATA / "dirty/alerts_dirty.json"), True, "two")
    bronze.append_batch(spark, a, "bronze.t_two")
    bronze.append_batch(spark, b, "bronze.t_two")
    assert spark.table("bronze.t_two").count() == 28
