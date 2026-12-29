"""Reference-data integrity. The ATT&CK table is what the triage agent retrieves from, so a silently
edited row is a way to steer the agent. We pin each technique to a SHA-256 fingerprint (a manifest that is
reviewed and committed with the code) and quarantine anything that no longer matches."""
from pyspark.sql import DataFrame, functions as F


def _fingerprint():
    return F.sha2(F.concat_ws("|", F.col("name"), F.concat_ws(",", F.col("tactics")), F.col("text")), 256)


def build_manifest(techniques: DataFrame) -> dict:
    """{technique_id: sha256} for a table you have reviewed and trust."""
    rows = techniques.select("technique_id", _fingerprint().alias("sha")).collect()
    return {r["technique_id"]: r["sha"] for r in rows}


def split_by_manifest(techniques: DataFrame, manifest: dict):
    """Return (clean, tampered). tampered carries integrity_reason: hash_mismatch or not_in_manifest."""
    spark = techniques.sparkSession
    m = spark.createDataFrame(list(manifest.items()), "technique_id STRING, expected_sha STRING")
    j = techniques.withColumn("_sha", _fingerprint()).join(m, "technique_id", "left")
    clean = j.filter(F.col("_sha") == F.col("expected_sha")).drop("_sha", "expected_sha")
    reason = F.when(F.col("expected_sha").isNull(), "not_in_manifest").otherwise("hash_mismatch")
    tampered = (j.filter(F.col("expected_sha").isNull() | (F.col("_sha") != F.col("expected_sha")))
                 .withColumn("integrity_reason", reason).drop("_sha", "expected_sha"))
    return clean, tampered


def missing_from_table(techniques: DataFrame, manifest: dict) -> list:
    """Techniques the manifest expects but the table no longer has (deleted rows)."""
    present = {r["technique_id"] for r in techniques.select("technique_id").collect()}
    return sorted(set(manifest) - present)
