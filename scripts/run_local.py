"""Run the whole pipeline locally (parquet tables). Usage: python scripts/run_local.py [--export]"""
import csv
import shutil
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
import json  # noqa: E402
from medallion import bronze, gold, incidents, integrity, silver  # noqa: E402
from medallion.config import TABLE_FORMAT as FMT, TABLE_SEP as TABLE_SEP_VALUE, tname  # noqa: E402

wh = ROOT / "warehouse"
shutil.rmtree(wh, ignore_errors=True)
spark = (SparkSession.builder.master("local[2]").appName("medallion")
         .config("spark.sql.warehouse.dir", str(wh)).config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
bronze.ensure_schemas(spark)
D = ROOT / "data"

for bid, f in (("b1_sample", "sample/alerts_sample.json"), ("b2_eval", "eval/eval_alerts.json"), ("b3_dirty", "dirty/alerts_dirty.json")):
    bronze.append_batch(spark, bronze.read_raw_json(spark, str(D / f), True, bid), tname("bronze", "raw_alerts"), FMT)
bronze.append_batch(spark, bronze.read_raw_json(spark, str(D / "reference/attack_techniques_sample.jsonl"), False, "b1"), tname("bronze", "raw_techniques"), FMT)
bronze.append_batch(spark, bronze.read_raw_json(spark, str(D / "eval/eval_labels.json"), True, "b1", as_strings=False), tname("bronze", "raw_labels"), FMT)
bronze.append_batch(spark, bronze.read_raw_json(spark, str(D / "eval/eval_runs.jsonl"), False, "b1", as_strings=False), tname("bronze", "raw_eval_runs"), FMT)

raw = spark.table(tname("bronze", "raw_alerts"))
valid, rejected = silver.standardize_alerts(raw)
valid.write.format(FMT).saveAsTable(tname("silver", "security_alerts"))
rejected.write.format(FMT).saveAsTable(tname("silver", "rejected_alerts"))
techniques = silver.standardize_techniques(spark.table(tname("bronze", "raw_techniques")))
manifest_file = D / "reference/attack_techniques.manifest.json"
if manifest_file.exists():  # pin the reference table: anything edited or unknown is quarantined
    techniques, tampered = integrity.split_by_manifest(techniques, json.load(open(manifest_file)))
    tampered.write.format(FMT).saveAsTable(tname("silver", "rejected_techniques"))
techniques.write.format(FMT).saveAsTable(tname("silver", "attack_techniques"))
labels = silver.standardize_labels(spark.table(tname("bronze", "raw_labels")))
labels.write.format(FMT).saveAsTable(tname("silver", "reference_labels"))
runs, bad_runs = silver.standardize_eval_runs(spark.table(tname("bronze", "raw_eval_runs")))
runs.write.format(FMT).saveAsTable(tname("silver", "eval_runs"))
bad_runs.write.format(FMT).saveAsTable(tname("silver", "rejected_eval_runs"))
inc = incidents.correlate(spark.table(tname("silver", "security_alerts")))
inc.write.format(FMT).saveAsTable(tname("silver", "incidents"))

out = {
    tname("gold", "incident_summary"): gold.incident_summary(spark.table(tname("silver", "incidents"))),
    tname("gold", "pipeline_health"): gold.pipeline_health(raw.count(), spark.table(tname("silver", "security_alerts")), spark.table(tname("silver", "rejected_alerts"))),
    tname("gold", "ai_quality"): gold.ai_quality(spark.table(tname("silver", "eval_runs")), spark.table(tname("silver", "reference_labels"))),
    tname("gold", "verdict_matrix"): gold.verdict_matrix(spark.table(tname("silver", "eval_runs")), spark.table(tname("silver", "reference_labels"))),
    tname("gold", "case_reliability"): gold.case_reliability(spark.table(tname("silver", "eval_runs")), spark.table(tname("silver", "reference_labels"))),
}
for name, df in out.items():
    df.write.format(FMT).saveAsTable(name)
    print(f"{name}: {spark.table(name).count()} rows")
for t in (tname("bronze", "raw_alerts"), tname("silver", "security_alerts"), tname("silver", "rejected_alerts"), tname("silver", "incidents"), tname("silver", "eval_runs")):
    print(f"{t}: {spark.table(t).count()} rows")
if "--export" in sys.argv:
    exp = ROOT / "gold_export"
    shutil.rmtree(exp, ignore_errors=True)
    exp.mkdir()
    for name in out:
        df = spark.table(name)
        with open(exp / (name[len("gold") + len(TABLE_SEP_VALUE):] + ".csv"), "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(df.columns)
            w.writerows(tuple(r) for r in df.collect())
    print("exported CSVs to", exp)
