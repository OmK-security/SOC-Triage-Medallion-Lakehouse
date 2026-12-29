"""Generate the three Fabric/Databricks notebooks (.ipynb) into notebooks/.

The notebooks import the same tested package (src/medallion) that the local tests use.
Upload src/medallion to <lakehouse>/Files/code/medallion and data/ to <lakehouse>/Files/data first.
"""
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "notebooks"
OUT.mkdir(exist_ok=True)

SETUP = '''# --- Setup: edit nothing here unless a cell below tells you to ---
import os, sys
os.environ["MEDALLION_FORMAT"] = "delta"   # Delta tables
os.environ["MEDALLION_SEP"] = "_"          # plain lakehouse: tables are named bronze_raw_alerts, silver_incidents, ...
CODE_DIR = "/lakehouse/default/Files/code"  # where you uploaded the medallion package
DATA_DIR = "Files/data"                     # where you uploaded the data folder
sys.path.insert(0, CODE_DIR)
from medallion import bronze, silver, incidents, gold
from medallion.config import TABLE_FORMAT as FMT, tname
print("format:", FMT, "| example table name:", tname("bronze", "raw_alerts"))'''


def nb(title, intro, cells):
    md = lambda t: {"cell_type": "markdown", "metadata": {}, "source": t.splitlines(True)}
    code = lambda t: {"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [], "source": t.splitlines(True)}
    allc = [md(f"# {title}\n\n{intro}\n\n> Status: written and logic-tested locally. Not yet run on Fabric unless the README says so."), code(SETUP)]
    for kind, text in cells:
        allc.append(md(text) if kind == "md" else code(text))
    return {"cells": allc, "metadata": {"language_info": {"name": "python"}, "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"}}, "nbformat": 4, "nbformat_minor": 5}


NB1 = nb("01 Bronze: land the raw data",
         "Bronze keeps every record exactly as received plus load metadata (batch id, source file, ingestion time). Nothing is fixed or dropped here. Re-running a batch id writes nothing.",
         [("md", "## Load alerts, ATT&CK reference data, eval labels and eval runs"),
          ("code", '''bronze.ensure_schemas(spark)
batches = [("b1_sample", "sample/alerts_sample.json"), ("b2_eval", "eval/eval_alerts.json"), ("b3_dirty", "dirty/alerts_dirty.json")]
for bid, f in batches:
    n = bronze.append_batch(spark, bronze.read_raw_json(spark, f"{DATA_DIR}/{f}", True, bid), tname("bronze", "raw_alerts"), FMT)
    print(bid, "rows written:", n)
print("techniques:", bronze.append_batch(spark, bronze.read_raw_json(spark, f"{DATA_DIR}/reference/attack_techniques_sample.jsonl", False, "b1"), tname("bronze", "raw_techniques"), FMT))
print("labels:", bronze.append_batch(spark, bronze.read_raw_json(spark, f"{DATA_DIR}/eval/eval_labels.json", True, "b1", as_strings=False), tname("bronze", "raw_labels"), FMT))
print("eval runs:", bronze.append_batch(spark, bronze.read_raw_json(spark, f"{DATA_DIR}/eval/eval_runs.jsonl", False, "b1", as_strings=False), tname("bronze", "raw_eval_runs"), FMT))'''),
          ("md", "## Check: expected 65 raw alerts. Run this cell twice; the second run must write 0 rows."),
          ("code", 'print(spark.table(tname("bronze", "raw_alerts")).count())\ndisplay(spark.table(tname("bronze", "raw_alerts")).limit(5)) if "display" in globals() else None')])

NB2 = nb("02 Silver: validate, quarantine, correlate",
         "Silver parses and validates. Bad rows go to a quarantine table with a reason, duplicates are removed, and alerts are grouped into incidents by quiet-gap sessions (30 minutes per source IP and host).",
         [("code", '''raw = spark.table(tname("bronze", "raw_alerts"))
valid, rejected = silver.standardize_alerts(raw)
valid.write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "security_alerts"))
rejected.write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "rejected_alerts"))
silver.standardize_techniques(spark.table(tname("bronze", "raw_techniques"))).write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "attack_techniques"))
labels = silver.standardize_labels(spark.table(tname("bronze", "raw_labels")))
labels.write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "reference_labels"))
runs, bad_runs = silver.standardize_eval_runs(spark.table(tname("bronze", "raw_eval_runs")))
runs.write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "eval_runs"))
bad_runs.write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "rejected_eval_runs"))
inc = incidents.correlate(spark.table(tname("silver", "security_alerts")))
inc.write.format(FMT).mode("overwrite").saveAsTable(tname("silver", "incidents"))
for t in ("security_alerts", "rejected_alerts", "attack_techniques", "reference_labels", "eval_runs", "incidents"):
    print(t, spark.table(tname("silver", t)).count())'''),
          ("md", "## Check: expected valid 59, rejected 5, one duplicate removed"),
          ("code", 'spark.table(tname("silver", "rejected_alerts")).groupBy("reject_reason").count().show()')])

NB3 = nb("03 Gold: honest, report-ready tables",
         "Gold tables feed the Power BI page. The agent's output is an AI assessment; the only reference answer is the label the test author wrote. There are no real analyst decisions in this data.",
         [("code", '''si = lambda n: spark.table(tname("silver", n))
raw_count = spark.table(tname("bronze", "raw_alerts")).count()
out = {
    "incident_summary": gold.incident_summary(si("incidents")),
    "pipeline_health": gold.pipeline_health(raw_count, si("security_alerts"), si("rejected_alerts")),
    "ai_quality": gold.ai_quality(si("eval_runs"), si("reference_labels")),
    "verdict_matrix": gold.verdict_matrix(si("eval_runs"), si("reference_labels")),
    "case_reliability": gold.case_reliability(si("eval_runs"), si("reference_labels")),
}
for name, df in out.items():
    df.write.format(FMT).mode("overwrite").saveAsTable(tname("gold", name))
    print(name, spark.table(tname("gold", name)).count())'''),
          ("md", "## Look at the AI-quality table (use the table view in Fabric)"),
          ("code", 'spark.table(tname("gold", "ai_quality")).show(20, truncate=False)\nspark.table(tname("gold", "verdict_matrix")).show(truncate=False)')])

for name, book in (("01_bronze.ipynb", NB1), ("02_silver_incidents.ipynb", NB2), ("03_gold.ipynb", NB3)):
    (OUT / name).write_text(json.dumps(book, indent=1))
print("wrote", sorted(p.name for p in OUT.glob("*.ipynb")))
