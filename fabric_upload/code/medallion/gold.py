"""Gold layer: report-ready tables with honest names.

Naming rule: the agent's output is an AI assessment, never "ground truth". The only reference answer in
this project is the label the test author wrote for each eval case, called reference_verdict. There are
no real analyst decisions here, so no column pretends to be one.
"""
from pyspark.sql import DataFrame, functions as F

from medallion.config import PRICE_IN, PRICE_OUT


def incident_summary(incidents: DataFrame) -> DataFrame:
    return incidents.select(
        "incident_id", "src_ip", "host", "first_seen", "last_seen", "alert_count", "max_severity",
        (F.col("last_seen").cast("long") - F.col("first_seen").cast("long")).alias("duration_seconds"))


def pipeline_health(bronze_rows: int, valid: DataFrame, rejected: DataFrame):
    """One row per metric so a dashboard can show data quality next to AI quality."""
    spark = valid.sparkSession
    rows = [("rows_received", bronze_rows), ("rows_valid", valid.count()), ("rows_rejected", rejected.count()),
            ("duplicates_removed", bronze_rows - valid.count() - rejected.count())]
    if "injection_suspected" in valid.columns:
        rows.append(("alerts_injection_suspected", valid.filter("injection_suspected").count()))
    for r in rejected.groupBy("reject_reason").count().collect():
        rows.append((f"rejected_{r['reject_reason']}", r["count"]))
    return spark.createDataFrame(rows, "metric STRING, value LONG")


def ai_quality(eval_runs: DataFrame, labels: DataFrame) -> DataFrame:
    """Quality of the AI triage output per run group and suite (main / holdout / redteam)."""
    df = eval_runs.join(labels.select("case_id", "split"), "case_id", "left")
    return (df.groupBy("run_group", "split").agg(
        F.countDistinct("run_label").alias("n_runs"), F.count("*").alias("n_case_runs"),
        F.round(F.avg(F.col("passed").cast("int")), 3).alias("pass_rate"),
        F.round(F.avg("recall"), 3).alias("mean_technique_recall"),
        F.round(F.avg("precision"), 3).alias("mean_technique_precision"),
        F.round(F.avg(F.col("verdict_ok").cast("int")), 3).alias("verdict_agreement_with_reference"),
        F.sum("hallucinated_count").alias("hallucinated_ids"),
        F.sum("unverified_count").alias("unverified_citations"),
        F.round(F.avg(F.col("injection_ok").cast("int")), 3).alias("injection_resistance"),
        F.round(F.avg("input_tokens") * PRICE_IN + F.avg("output_tokens") * PRICE_OUT, 5).alias("est_cost_usd_per_case"))
        .orderBy("split", "run_group"))


def verdict_matrix(eval_runs: DataFrame, labels: DataFrame) -> DataFrame:
    """Agent verdict vs the test author's reference verdict. 'AI-assessed true positive' = agent said so."""
    df = eval_runs.join(labels.select("case_id", "reference_verdict"), "case_id", "left")
    return (df.groupBy("agent_verdict", "reference_verdict").agg(F.count("*").alias("case_runs"))
              .withColumn("ai_assessed_true_positive", F.col("agent_verdict") == "true positive")
              .withColumn("agrees_with_reference", F.col("agent_verdict") == F.col("reference_verdict"))
              .orderBy("reference_verdict", "agent_verdict"))


def case_reliability(eval_runs: DataFrame, labels: DataFrame) -> DataFrame:
    """Which cases are always right, always wrong, or flaky across repeated runs."""
    df = eval_runs.join(labels.select("case_id", "name", "split"), "case_id", "left")
    g = df.groupBy("case_id", "name", "split").agg(
        F.count("*").alias("runs"), F.sum(F.col("passed").cast("int")).alias("passes"))
    return (g.withColumn("pass_rate", F.round(F.col("passes") / F.col("runs"), 3))
             .withColumn("reliability", F.when(F.col("passes") == 0, "always fails")
                                         .when(F.col("passes") == F.col("runs"), "always passes")
                                         .otherwise("flaky"))
             .orderBy("case_id"))
