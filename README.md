# soc-triage-medallion-lakehouse

**Question this project asks: what changes when SOC alert-triage data lives in a lakehouse?**

A bronze / silver / gold (medallion) pipeline for security alerts and for the quality results of an AI
alert-triage agent ([alert-triage-agent](https://github.com/OmK-security/alert-triage-agent)).

> **Status: complete for its stated scope; open items are listed under Limits.** Tested locally with PySpark
> (54 tests, including attack tests). On **28 Dec 2026** the three notebooks in `notebooks/` were run end to end on
> **Microsoft Fabric** (details and screenshots below). The security hardening that followed was verified locally
> and has **not** been re-run on Fabric. The design is platform-neutral (environment variables switch parquet to
> Delta and flat table names).

## Verified on Fabric (28 Dec 2026)

What ran, exactly:
- **Where:** Fabric workspace on a pay-as-you-go **F2** capacity (West US 3), plain lakehouse (no schemas), **Delta** tables
  named `bronze_*`, `silver_*`, `gold_*`. The free Fabric trial was not available for my account, so this used a paid capacity
  that I paused after about an hour of use.
- **What:** the three notebooks, in order, with the same tested package (`src/medallion`) uploaded to the lakehouse.
- **Results matched the local run exactly:** 65 raw alerts; 59 valid, 5 rejected (one per reject reason), 54 incidents;
  47 reference labels, 530 eval case-runs; gold tables of 54 / 9 / 14 / 8 / 47 rows.
- **Idempotent load:** re-running the bronze load wrote **0** rows and the raw alert count stayed 65.
- **Silver and gold were hardened after this run** (see Security below). The local pipeline gives the same table sizes;
  I have not re-run those two notebooks on Fabric since.
- **Spark runtime version was not recorded**, so I can't say which one it was. The silver `try_to_timestamp` code ran without change.

Screenshots: [first bronze run](docs/screenshots/01_bronze_first_run.png) |
[re-run writes 0](docs/screenshots/02_bronze_rerun_writes_zero.png) |
[silver counts](docs/screenshots/03_silver_counts.png) | [reject reasons](docs/screenshots/04_silver_reject_reasons.png) |
[gold counts](docs/screenshots/05_gold_counts.png) | [ai_quality](docs/screenshots/06_gold_ai_quality.png) |
[verdict matrix](docs/screenshots/07_gold_verdict_matrix.png) | [lakehouse tables](docs/screenshots/08_lakehouse_tables.png)

Things that went wrong, and what they taught me (details in `docs/fabric_steps.md`):
- On an F2, a second Spark session fails with `TooManyRequestsForCapacity`. A crashed browser had left a session running.
  Fix: stop one notebook's session before starting another.
- A capacity bills by the hour while it is running, not while it is busy. Pausing it is part of the workflow.

## Layers

| Layer | What it holds | Rule |
|---|---|---|
| bronze | raw alerts, ATT&CK techniques, eval labels, eval runs | append-only, keeps the raw payload and batch id; a batch id loads once |
| silver | validated alerts, `rejected_alerts` quarantine with a reason, de-duplicated techniques, typed eval runs, incidents | bad rows are quarantined, never silently dropped or fixed |
| gold | `incident_summary`, `pipeline_health`, `ai_quality`, `verdict_matrix`, `case_reliability` | honest column names, ready for a dashboard |

## Two design choices worth defending

1. **Gap-based incidents, not fixed 30-minute buckets.** Alerts from the same source IP and host stay in
   one incident until 30 quiet minutes pass. Fixed buckets split 11:29 and 11:31 into two incidents.
   Trade-off: an incident ID can change if an earlier alert arrives late.
2. **Honest metric names.** The agent's output is an *AI assessment*, so the gold tables say
   `ai_assessed_true_positive`. The only reference answer is `reference_verdict`, a label the test author wrote
   for each eval case. **There are no real analyst decisions in this data, so no column pretends to be one.**

## Security: threat model and attack tests

[`docs/threat_model.md`](docs/threat_model.md) lists seven threats with a test for each (`tests/test_threats.py`).
One attack test found a real flaw in my first version: **a re-sent `alert_id` with lower severity silently replaced the
original alert** ("latest copy wins"). Now the first copy wins and a conflicting copy is quarantined where it can be
seen. Other controls: injection-phrase tripwire (honestly labelled as weak), future-dated alert rejection, and a
hash manifest that pins the ATT&CK reference table.

## What the AI-quality tables show (from 530 saved eval case-runs)

Every saved run used one model (Gemini 2.5 Flash, per the agent repo), so this compares **prompt and
retrieval changes over time, not different models**. Run groups are named after the saved result files
(`base`, `topk`, `instr`, `final_main`, ...). Cost columns are estimates at Gemini 2.5 Flash list prices.
Runs were re-scored with the agent repo's current scoring rules and labels, so groups are comparable.

Notes on reading the tables:
- `pass_rate` is the strict agent-repo rule (technique recall and precision, verdict, no hallucinated or
  unverified IDs, injection and containment checks all must pass).
- `verdict_agreement_with_reference` counts the author's acceptable alternative verdicts;
  `verdict_matrix` is strict. They can differ on purpose.
- `unparsed` in `verdict_matrix` means the agent's report had no verdict line. That is a finding, not noise.
- Cases with no expected techniques are left out of mean recall.

## Data

| File | What it is |
|---|---|
| `data/sample/alerts_sample.json` | the agent repo's 3 sample alerts |
| `data/eval/eval_alerts.json` | 48 alerts from the agent's 47 eval cases (labels kept out) |
| `data/eval/eval_labels.json` | reference labels and split (main / holdout / redteam) |
| `data/eval/eval_runs.jsonl` | 530 flattened, re-scored eval case-runs |
| `data/reference/attack_techniques_sample.jsonl` | 41 MITRE ATT&CK techniques (pinned by `attack_techniques.manifest.json`) |
| `data/dirty/alerts_dirty.json` | 14 hand-written records with deliberate defects (bad time, unknown source, duplicates, prompt-injection text) |

Everything is synthetic or lab data. Rebuild it with `python scripts/build_data.py <path to alert-triage-agent>`.

## Run it

```
pip install pyspark pytest
python -m pytest                      # 54 tests
python scripts/run_local.py --export  # builds all tables, writes gold_export/*.csv for Power BI
```
Tested with Python 3.13, PySpark 4.3 and Java 21. Spark 4 raises on malformed timestamps unless you use
`try_to_timestamp`, which is what silver uses. Behavior on other Spark runtimes is untested.

## Limits

- Small data (48 alerts, 47 eval cases): this shows design and correctness, not scale.
- Reference labels were written by the test author, so "agreement" is agreement with that author.
- One run on Fabric, on a small synthetic dataset: this shows the design runs there, not how it performs at scale. Not run on Databricks. No real Wazuh or Suricata lab alerts yet.
- Threat model: one open item (the ATT&CK manifest check is not yet in the Fabric notebooks), and the Fabric run predates the silver and gold hardening changes. See `docs/threat_model.md`.

## License
MIT
