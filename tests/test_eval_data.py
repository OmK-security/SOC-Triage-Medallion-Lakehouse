import json

from conftest import DATA
from medallion import incidents, silver


def test_eval_alerts_form_one_incident_per_case(spark, raw_alerts):
    labels = json.load(open(DATA / "eval/eval_labels.json"))
    valid, rej = silver.standardize_alerts(raw_alerts(json.load(open(DATA / "eval/eval_alerts.json"))))
    assert valid.count() == 48 and rej.count() == 0
    inc = incidents.correlate(valid)
    assert inc.count() == len(labels) == 47
    owner = {a: l["case_id"] for l in labels for a in l["alert_ids"]}
    for r in inc.collect():
        assert len({owner[a] for a in r["alert_ids"]}) == 1  # an incident never mixes two cases


def test_labels_never_leak_into_alert_data():
    alerts = json.load(open(DATA / "eval/eval_alerts.json"))
    assert not any("expected" in a or "verdict" in a for a in alerts)
    assert not any("expected" in json.dumps(a).lower() for a in alerts)
