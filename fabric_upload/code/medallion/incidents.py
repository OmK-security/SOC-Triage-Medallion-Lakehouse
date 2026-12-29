"""Group alerts into incidents. A new incident starts after SESSION_GAP_SECONDS of silence for the
same (src_ip, host). This avoids fixed time buckets, which split related alerts at the bucket edge."""
from pyspark.sql import DataFrame, Window, functions as F

from medallion.config import SEVERITY_RANK, SESSION_GAP_SECONDS


def correlate(valid_alerts: DataFrame, gap_seconds: int = SESSION_GAP_SECONDS) -> DataFrame:
    df = (valid_alerts.withColumn("_ip", F.coalesce("src_ip", F.lit("")))
                      .withColumn("_host", F.coalesce("host", F.lit(""))))
    w = Window.partitionBy("_ip", "_host").orderBy("event_time", "alert_id")
    prev = F.lag("event_time").over(w)
    new = F.when(prev.isNull() | ((F.col("event_time").cast("long") - prev.cast("long")) > gap_seconds), 1).otherwise(0)
    df = df.withColumn("_new", new)
    df = df.withColumn("_session", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    rank = F.create_map(*[x for k, v in SEVERITY_RANK.items() for x in (F.lit(k), F.lit(v))])
    inv = F.create_map(*[x for k, v in SEVERITY_RANK.items() for x in (F.lit(v), F.lit(k))])
    df = df.withColumn("_rank", rank[F.col("severity")])
    g = df.groupBy("_ip", "_host", "_session").agg(
        F.min("event_time").alias("first_seen"), F.max("event_time").alias("last_seen"),
        F.count("*").alias("alert_count"), F.max("_rank").alias("_maxrank"),
        F.array_sort(F.collect_list("alert_id")).alias("alert_ids"),
        F.to_json(F.array_sort(F.collect_list(F.struct(
            F.col("event_time").cast("string").alias("t"), "alert_id", "signature", "severity", "source")))
        ).alias("evidence_json"))
    return g.select(
        F.substring(F.sha2(F.concat_ws("|", "_ip", "_host", F.col("first_seen").cast("string")), 256), 1, 16).alias("incident_id"),
        F.when(F.col("_ip") == "", None).otherwise(F.col("_ip")).alias("src_ip"),
        F.when(F.col("_host") == "", None).otherwise(F.col("_host")).alias("host"),
        "first_seen", "last_seen", "alert_count",
        inv[F.col("_maxrank")].alias("max_severity"), "alert_ids", "evidence_json")
