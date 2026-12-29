"""Run the three notebooks' code cells locally, to test the notebook logic before Fabric.

Swaps the Fabric paths in the setup cell for local ones and forces parquet. This proves the
notebook code works with the package; it does NOT prove anything about Fabric itself.
Usage: python scripts/run_notebooks_locally.py
"""
import json
import shutil
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
wh = ROOT / "warehouse_nb"
shutil.rmtree(wh, ignore_errors=True)
spark = (SparkSession.builder.master("local[2]").appName("nb-local").config("spark.sql.warehouse.dir", str(wh))
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
ns = {"spark": spark}
for name in ("01_bronze.ipynb", "02_silver_incidents.ipynb", "03_gold.ipynb"):
    nb = json.load(open(ROOT / "notebooks" / name))
    for cell in nb["cells"]:
        if cell["cell_type"] != "code":
            continue
        src = "".join(cell["source"])
        src = (src.replace('os.environ["MEDALLION_FORMAT"] = "delta"', 'os.environ["MEDALLION_FORMAT"] = "parquet"')
                  .replace('CODE_DIR = "/lakehouse/default/Files/code"', f'CODE_DIR = r"{ROOT / "src"}"')
                  .replace('DATA_DIR = "Files/data"', f'DATA_DIR = r"{ROOT / "data"}"'))
        exec(compile(src, f"{name}", "exec"), ns)
print("NOTEBOOKS RAN OK")
