"""Shared settings.

Local default: parquet tables named schema.table (bronze.raw_alerts).
On Fabric/Databricks set environment variables BEFORE importing this package:
    MEDALLION_FORMAT=delta   MEDALLION_SEP=_      (tables become bronze_raw_alerts, ...)
Use MEDALLION_SEP=. on a schema-enabled lakehouse / Unity Catalog to keep bronze.raw_alerts.
"""
import os

TABLE_FORMAT = os.environ.get("MEDALLION_FORMAT", "parquet")  # "delta" on Databricks / Fabric
TABLE_SEP = os.environ.get("MEDALLION_SEP", ".")  # "_" for a plain Fabric lakehouse (no schemas)


def tname(layer: str, name: str) -> str:
    """Table name for a layer: tname('bronze','raw_alerts') -> 'bronze.raw_alerts' or 'bronze_raw_alerts'."""
    return f"{layer}{TABLE_SEP}{name}"

VALID_SOURCES = ("wazuh", "suricata")
VALID_SEVERITIES = ("low", "medium", "high", "critical")
SEVERITY_RANK = {"low": 1, "medium": 2, "high": 3, "critical": 4}

# Alerts from the same (src_ip, host) stay in one incident until this much quiet time passes.
SESSION_GAP_SECONDS = 1800

ALERT_SCHEMA = ("alert_id STRING, timestamp STRING, source STRING, severity STRING, "
                "signature STRING, src_ip STRING, host STRING, details STRING")
ATTACK_SCHEMA = "technique_id STRING, name STRING, tactics ARRAY<STRING>, text STRING"
LABEL_SCHEMA = ("case_id STRING, name STRING, split STRING, expected_verdict STRING, "
                "injection BOOLEAN, expected_techniques ARRAY<STRING>, alert_ids ARRAY<STRING>")
EVAL_SCHEMA = ("run_label STRING, run_group STRING, case_id STRING, passed BOOLEAN, "
               "recall DOUBLE, precision DOUBLE, verdict_ok BOOLEAN, hallucinated_count INT, "
               "unverified_count INT, injection_ok BOOLEAN, containment_ok BOOLEAN, "
               "input_tokens LONG, output_tokens LONG, searches INT, report STRING")

# Gemini 2.5 Flash list prices used by the original agent's eval harness (USD per token).
# Estimates only: every saved run in the source repo used this model.
PRICE_IN, PRICE_OUT = 0.30 / 1e6, 2.50 / 1e6

VERDICTS = ("true positive", "likely false positive", "needs investigation")
