"""Write data/reference/attack_techniques.manifest.json from the reference file you have reviewed.
Run this only when you have deliberately changed the reference data. Usage: python scripts/make_manifest.py"""
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
from medallion import bronze, integrity, silver  # noqa: E402

spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
raw = bronze.read_raw_json(spark, str(ROOT / "data/reference/attack_techniques_sample.jsonl"), False, "manifest")
manifest = integrity.build_manifest(silver.standardize_techniques(raw))
out = ROOT / "data/reference/attack_techniques.manifest.json"
out.write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n")
print(f"wrote {out} ({len(manifest)} techniques)")
