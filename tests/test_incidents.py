from conftest import alert
from medallion import incidents, silver


def inc(raw_alerts, rows, gap=1800):
    valid, _ = silver.standardize_alerts(raw_alerts(rows))
    return incidents.correlate(valid, gap).collect()


def test_alerts_within_gap_merge(spark, raw_alerts):
    r = inc(raw_alerts, [alert("A", "2026-10-01T10:00:00Z"), alert("B", "2026-10-01T10:20:00Z")])
    assert len(r) == 1 and r[0]["alert_count"] == 2 and r[0]["alert_ids"] == ["A", "B"]


def test_gap_splits_incidents(spark, raw_alerts):
    assert len(inc(raw_alerts, [alert("A", "2026-10-01T10:00:00Z"), alert("B", "2026-10-01T12:00:00Z")])) == 2


def test_no_split_at_clock_boundary(spark, raw_alerts):
    # a fixed 30-minute bucket would split 11:29 and 11:31
    assert len(inc(raw_alerts, [alert("A", "2026-10-01T11:29:00Z"), alert("B", "2026-10-01T11:31:00Z")])) == 1


def test_different_entities_do_not_merge(spark, raw_alerts):
    assert len(inc(raw_alerts, [alert("A"), alert("B", host="web-02")])) == 2


def test_max_severity_and_null_host(spark, raw_alerts):
    r = inc(raw_alerts, [alert("A", severity="low", host=None), alert("B", "2026-10-01T10:05:00Z", severity="critical", host=None)])
    assert len(r) == 1 and r[0]["max_severity"] == "critical" and r[0]["host"] is None


def test_incident_id_is_stable(spark, raw_alerts):
    rows = [alert("A"), alert("B", "2026-10-01T10:05:00Z")]
    assert inc(raw_alerts, rows)[0]["incident_id"] == inc(raw_alerts, list(reversed(rows)))[0]["incident_id"]


def test_dirty_file_incident_count(spark, raw_alerts):
    import json
    from conftest import DATA
    valid, _ = silver.standardize_alerts(raw_alerts(json.load(open(DATA / "dirty/alerts_dirty.json"))))
    assert incidents.correlate(valid).count() == 6
