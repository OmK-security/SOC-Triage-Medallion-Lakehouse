"""Bronze layer: keep the raw record exactly as received, plus load metadata. Never fix data here."""
from pyspark.sql import DataFrame, SparkSession, functions as F


def ensure_schemas(spark: SparkSession) -> None:
    """Create bronze/silver/gold schemas. With a flat naming scheme (MEDALLION_SEP=_) there is nothing to create."""
    from medallion.config import TABLE_SEP
    if TABLE_SEP != ".":
        return
    for s in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {s}")


def read_raw_json(spark: SparkSession, path: str, multiline: bool, batch_id: str,
                  as_strings: bool = True) -> DataFrame:
    """Read a JSON file. Untrusted feeds (alerts) are read as strings so bad types are never silently
    coerced; our own typed export (eval runs) is read with its types kept."""
    df = (spark.read.option("multiLine", multiline).option("primitivesAsString", as_strings).json(path))
    return (df.select(F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("raw_payload"))
              .withColumn("batch_id", F.lit(batch_id))
              .withColumn("source_file", F.lit(path))
              .withColumn("ingestion_time", F.current_timestamp()))


def append_batch(spark: SparkSession, new_rows: DataFrame, table: str, fmt: str = "parquet") -> int:
    """Append a batch once. Re-running the same batch_id writes nothing (idempotent load)."""
    batch_id = new_rows.select("batch_id").first()["batch_id"]
    if spark.catalog.tableExists(table):
        if spark.table(table).filter(F.col("batch_id") == batch_id).limit(1).count() > 0:
            return 0
    n = new_rows.count()
    new_rows.write.format(fmt).mode("append").saveAsTable(table)
    return n
