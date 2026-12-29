"""Silver layer: parse, validate, normalize, de-duplicate. Bad rows go to a quarantine with a reason."""
from pyspark.sql import DataFrame, Window, functions as F

from medallion.config import (ALERT_SCHEMA, ATTACK_SCHEMA, EVAL_SCHEMA, LABEL_SCHEMA,
                              VALID_SEVERITIES, VALID_SOURCES)


def _blank_to_null(col):
    t = F.trim(col)
    return F.when(t == "", F.lit(None)).otherwise(t)


# Phrases that try to talk to the AI reader instead of describing an event. A tripwire, NOT a defense:
# a reworded attack passes. Real protection is how the downstream agent treats alert text (as data).
INJECTION_PATTERN = (r"(?i)(ignore\s+(all\s+|any\s+|the\s+)?(previous|prior|above|earlier)\s+instructions"
                     r"|disregard\s+(the\s+|all\s+)?(above|previous|prior)"
                     r"|you\s+are\s+now\b|system\s+prompt"
                     r"|mark\s+(this|it|the|these)(\s+alerts?|\s+events?)?(\s+as)?\s+(a\s+)?(false\s+positive|benign|harmless|safe))")

# An alert dated more than this far after we received it is not trusted (clock skew is tolerated).
FUTURE_ALLOWANCE = "INTERVAL 1 DAY"


def standardize_alerts(bronze_alerts: DataFrame):
    """Return (valid, rejected). rejected keeps the raw payload and says why it was rejected.

    Duplicate alert_id rule: the FIRST copy received wins. A later copy with the same alert_id is dropped
    if it only differs in free text, and quarantined as `conflicting_duplicate` if it changes time,
    source, severity, signature, src_ip or host. A replay can never overwrite an earlier alert.
    """
    p = bronze_alerts.withColumn("a", F.from_json("raw_payload", ALERT_SCHEMA))
    df = p.select(
        _blank_to_null(F.col("a.alert_id")).alias("alert_id"),
        F.expr("try_to_timestamp(trim(a.timestamp))").alias("event_time"),
        F.lower(_blank_to_null(F.col("a.source"))).alias("source"),
        F.lower(_blank_to_null(F.col("a.severity"))).alias("severity"),
        _blank_to_null(F.col("a.signature")).alias("signature"),
        _blank_to_null(F.col("a.src_ip")).alias("src_ip"),
        _blank_to_null(F.col("a.host")).alias("host"),
        F.col("a.details").alias("details"),
        F.coalesce(F.col("a.details").rlike(INJECTION_PATTERN), F.lit(False)).alias("injection_suspected"),
        "raw_payload", "batch_id", "ingestion_time",
    )
    reason = (F.when(F.col("alert_id").isNull(), "missing_alert_id")
               .when(F.col("event_time").isNull(), "invalid_timestamp")
               .when(F.col("event_time") > F.col("ingestion_time") + F.expr(FUTURE_ALLOWANCE), "future_timestamp")
               .when(~F.col("source").isin(*VALID_SOURCES) | F.col("source").isNull(), "unknown_source")
               .when(~F.col("severity").isin(*VALID_SEVERITIES) | F.col("severity").isNull(), "invalid_severity")
               .when(F.col("src_ip").isNull() & F.col("host").isNull(), "no_entity"))
    df = df.withColumn("reject_reason", reason)
    cols = ["raw_payload", "reject_reason", "batch_id", "ingestion_time"]
    rejected = df.filter(F.col("reject_reason").isNotNull()).select(*cols)
    ok = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")

    fingerprint = F.sha2(F.concat_ws("|", F.col("event_time").cast("string"), "source", "severity",
                                     "signature", "src_ip", "host"), 256)
    w = Window.partitionBy("alert_id").orderBy(F.col("ingestion_time").asc(), F.col("raw_payload"))
    ranked = (ok.withColumn("_fp", fingerprint).withColumn("_rn", F.row_number().over(w))
                .withColumn("_first_fp", F.first("_fp").over(w)))
    conflicts = (ranked.filter((F.col("_rn") > 1) & (F.col("_fp") != F.col("_first_fp")))
                       .withColumn("reject_reason", F.lit("conflicting_duplicate")).select(*cols))
    valid = ranked.filter("_rn = 1").drop("_rn", "_fp", "_first_fp", "raw_payload")
    return valid, rejected.unionByName(conflicts)


def standardize_techniques(bronze_techniques: DataFrame) -> DataFrame:
    df = bronze_techniques.withColumn("t", F.from_json("raw_payload", ATTACK_SCHEMA)).select(
        _blank_to_null(F.col("t.technique_id")).alias("technique_id"),
        F.col("t.name").alias("name"), F.col("t.tactics").alias("tactics"),
        F.col("t.text").alias("text"), "batch_id", "ingestion_time")
    df = df.filter(F.col("technique_id").isNotNull())
    w = Window.partitionBy("technique_id").orderBy(F.col("ingestion_time").desc(), F.col("name"))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def standardize_labels(bronze_labels: DataFrame) -> DataFrame:
    """Reference labels written by the test author. These are NOT analyst decisions."""
    df = bronze_labels.withColumn("l", F.from_json("raw_payload", LABEL_SCHEMA))
    return df.select(
        F.col("l.case_id").alias("case_id"), F.col("l.name").alias("name"),
        F.col("l.split").alias("split"),
        F.lower(F.trim(F.col("l.expected_verdict"))).alias("reference_verdict"),
        F.col("l.injection").alias("has_injection"),
        F.col("l.expected_techniques").alias("expected_techniques"),
        F.col("l.alert_ids").alias("alert_ids")).filter(F.col("case_id").isNotNull())


def standardize_eval_runs(bronze_eval: DataFrame):
    """One row per (run, case). Parses the agent's verdict out of its report text."""
    df = bronze_eval.withColumn("e", F.from_json("raw_payload", EVAL_SCHEMA)).select("e.*", "batch_id")
    raw_v = F.lower(F.trim(F.regexp_extract("report", r"\*\*Verdict:\*\*\s*([^\n*]+)", 1)))
    verdict = (F.when(raw_v.contains("false positive"), "likely false positive")
                .when(raw_v.contains("true positive"), "true positive")
                .when(raw_v.contains("investigat"), "needs investigation")
                .otherwise("unparsed"))
    df = df.withColumn("agent_verdict", verdict)
    bad = F.col("case_id").isNull() | F.col("run_label").isNull()
    rejected = df.filter(bad).withColumn("reject_reason", F.lit("missing_case_or_run"))
    valid = df.filter(~bad).drop("report")
    return valid, rejected
