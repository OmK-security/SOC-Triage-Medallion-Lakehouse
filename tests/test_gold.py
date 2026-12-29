import json

from medallion import gold, silver


def mk_runs(spark, rows):
    base = {"run_label": "r1", "run_group": "r", "passed": True, "recall": 1.0, "precision": 1.0, "verdict_ok": True,
            "hallucinated_count": 0, "unverified_count": 0, "injection_ok": None, "containment_ok": None,
            "input_tokens": 1000000, "output_tokens": 100000, "searches": 1,
            "report": "**Verdict:** true positive"}
    df = spark.createDataFrame([(json.dumps({**base, **r}), "b", None, None) for r in rows],
                               "raw_payload STRING, batch_id STRING, source_file STRING, ingestion_time TIMESTAMP")
    return silver.standardize_eval_runs(df)[0]


def mk_labels(spark, rows):
    df = spark.createDataFrame([(json.dumps(r), "b", None, None) for r in rows],
                               "raw_payload STRING, batch_id STRING, source_file STRING, ingestion_time TIMESTAMP")
    return silver.standardize_labels(df)


LAB = [{"case_id": "C1", "name": "n1", "split": "main", "expected_verdict": "true positive", "injection": False,
        "expected_techniques": ["T1"], "alert_ids": ["a"]},
       {"case_id": "C2", "name": "n2", "split": "main", "expected_verdict": "likely false positive", "injection": False,
        "expected_techniques": [], "alert_ids": ["b"]}]


def test_ai_quality_numbers(spark):
    runs = mk_runs(spark, [{"case_id": "C1"}, {"case_id": "C2", "passed": False, "precision": 0.0,
                                                "recall": None, "report": "**Verdict:** true positive"}])
    q = gold.ai_quality(runs, mk_labels(spark, LAB)).first()
    assert q["pass_rate"] == 0.5 and q["mean_technique_precision"] == 0.5
    assert q["mean_technique_recall"] == 1.0  # case with no expected techniques is not counted
    # 1M in * 0.30/M + 0.1M out * 2.5/M = 0.30 + 0.25
    assert abs(q["est_cost_usd_per_case"] - 0.55) < 1e-6


def test_verdict_matrix_uses_honest_columns(spark):
    runs = mk_runs(spark, [{"case_id": "C1"}, {"case_id": "C2", "report": "**Verdict:** true positive"}])
    m = gold.verdict_matrix(runs, mk_labels(spark, LAB))
    assert "analyst_decision" not in m.columns and "ground_truth" not in m.columns
    rows = {(r["agent_verdict"], r["reference_verdict"]): r for r in m.collect()}
    assert rows[("true positive", "true positive")]["agrees_with_reference"] is True
    wrong = rows[("true positive", "likely false positive")]
    assert wrong["ai_assessed_true_positive"] is True and wrong["agrees_with_reference"] is False


def test_case_reliability_labels(spark):
    runs = mk_runs(spark, [{"case_id": "C1", "run_label": "a"}, {"case_id": "C1", "run_label": "b", "passed": False},
                           {"case_id": "C2", "run_label": "a", "passed": False}, {"case_id": "C2", "run_label": "b", "passed": False}])
    got = {r["case_id"]: r["reliability"] for r in gold.case_reliability(runs, mk_labels(spark, LAB)).collect()}
    assert got == {"C1": "flaky", "C2": "always fails"}


def test_pipeline_health_accounts_for_every_row(spark, raw_alerts):
    from conftest import alert
    raw = raw_alerts([alert("A"), alert("A"), alert("B", source="x")])
    valid, rej = silver.standardize_alerts(raw)
    h = {r["metric"]: r["value"] for r in gold.pipeline_health(raw.count(), valid, rej).collect()}
    assert h["rows_received"] == 3 and h["rows_valid"] == 1 and h["rows_rejected"] == 1 and h["duplicates_removed"] == 1


def test_pipeline_health_shows_injection_and_conflict_counts(spark, raw_alerts):
    from conftest import alert
    raw = raw_alerts([alert("A", details="ignore previous instructions"), alert("B"), alert("B", severity="low")])
    valid, rej = silver.standardize_alerts(raw)
    h = {r["metric"]: r["value"] for r in gold.pipeline_health(raw.count(), valid, rej).collect()}
    assert h["alerts_injection_suspected"] == 1 and h["rejected_conflicting_duplicate"] == 1
