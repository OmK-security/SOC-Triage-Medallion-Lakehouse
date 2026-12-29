import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from medallion import bronze

DATA = Path(__file__).resolve().parent.parent / "data"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    wh = tmp_path_factory.mktemp("wh")
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.warehouse.dir", str(wh)).config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture()
def raw_alerts(spark, tmp_path):
    """Bronze-style DataFrame from a list of dicts (use to build tiny scenarios)."""
    def make(rows, batch_id="t"):
        make.n += 1
        path = tmp_path / f"{batch_id}_{make.n}.json"
        path.write_text(json.dumps(rows))
        return bronze.read_raw_json(spark, str(path), True, batch_id)
    make.n = 0
    return make


def alert(i, ts="2026-10-01T10:00:00Z", source="wazuh", severity="high", ip="10.0.0.5", host="web-01", details="d"):
    return {"alert_id": i, "timestamp": ts, "source": source, "severity": severity,
            "signature": "sig", "src_ip": ip, "host": host, "details": details}
