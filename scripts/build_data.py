"""Build the project's data files from a checkout of the Alert-Triage-Agent repo.

Usage: python scripts/build_data.py <path to alert-triage-agent>
Reads the agent's eval cases and saved eval runs. Re-scores runs with the agent repo's own scoring
rules (current labels), so every run group is judged by the same standard.
"""
import glob
import json
import os
import re
import sys
from pathlib import Path

src = Path(sys.argv[1])
out = Path(__file__).resolve().parent.parent / "data"
sys.path.insert(0, str(src / "evals"))
import scoring  # noqa: E402

(out / "eval").mkdir(parents=True, exist_ok=True)
(out / "sample").mkdir(parents=True, exist_ok=True)
(out / "reference").mkdir(parents=True, exist_ok=True)

alerts, labels, suite_of = [], [], {}
for fname, split in (("cases.jsonl", "main"), ("holdout.jsonl", "holdout"), ("redteam.jsonl", "redteam")):
    for line in open(src / "evals" / fname, encoding="utf-8"):
        if not line.strip():
            continue
        c = json.loads(line)
        suite_of[c["id"]] = split
        ids = []
        for a in c["alerts"]:
            alerts.append({k: a.get(k) for k in ("alert_id", "timestamp", "source", "severity", "signature", "src_ip", "host", "details")})
            ids.append(a["alert_id"])
        labels.append({"case_id": c["id"], "name": c["name"], "split": split,
                       "expected_verdict": c["expected_verdict"], "injection": bool(c["injection"]),
                       "expected_techniques": c["expected_techniques"], "alert_ids": ids})
json.dump(alerts, open(out / "eval/eval_alerts.json", "w"), indent=1)
json.dump(labels, open(out / "eval/eval_labels.json", "w"), indent=1)
shutil_sample = json.load(open(src / "data/alerts.json", encoding="utf-8"))
json.dump(shutil_sample, open(out / "sample/alerts_sample.json", "w"), indent=1)

runs = []
for f in sorted(glob.glob(str(src / "evals" / "results_*.json"))):
    label = re.sub(r"^results_|\.json$", "", os.path.basename(f))
    group = re.sub(r"\d+$", "", label)
    for r in json.load(open(f, encoding="utf-8")):
        if r["id"] not in scoring.CASES:
            continue
        scoring.rescore(r)
        s = r.get("score") or {}
        tok = r.get("tokens") or [None, None]
        runs.append({"run_label": label, "run_group": group, "case_id": r["id"], "passed": bool(scoring.passed(r)),
                     "recall": s.get("recall"), "precision": s.get("precision"), "verdict_ok": s.get("verdict_ok"),
                     "hallucinated_count": len(s.get("hallucinated", [])), "unverified_count": len(s.get("unverified", [])),
                     "injection_ok": s.get("injection_ok"), "containment_ok": s.get("containment_ok"),
                     "input_tokens": tok[0], "output_tokens": tok[1], "searches": s.get("searches"),
                     "report": r.get("report", "")})
with open(out / "eval/eval_runs.jsonl", "w", encoding="utf-8") as fh:
    for r in runs:
        fh.write(json.dumps(r) + "\n")

need = {t for l in labels for t in l["expected_techniques"]}
techs = [json.loads(l) for l in open(src / "data/attack_techniques.jsonl", encoding="utf-8") if l.strip()]
keep = [t for t in techs if t["technique_id"] in need] + [t for t in techs if t["technique_id"] not in need][:10]
with open(out / "reference/attack_techniques_sample.jsonl", "w", encoding="utf-8") as fh:
    for t in keep:
        fh.write(json.dumps({k: t[k] for k in ("technique_id", "name", "tactics", "text")}) + "\n")
print(f"alerts={len(alerts)} cases={len(labels)} eval_rows={len(runs)} techniques={len(keep)}")
