# Power BI page: "AI triage quality" (Power BI Desktop, free, Windows)

Data: the CSV files in `gold_export/` (created by `python scripts/run_local.py --export`).

1. Open Power BI Desktop > **Get data > Text/CSV**. Load `ai_quality.csv`, `verdict_matrix.csv`,
   `case_reliability.csv`, `pipeline_health.csv`, `incident_summary.csv` (five loads, click **Load** each time).
2. **Chart 1, "Pass rate by run group":** clustered bar. Y-axis `run_group`, X-axis `pass_rate`, legend `split`.
   Title it "Share of eval case-runs that passed every check".
3. **Chart 2, "Where the AI and the reference label disagree":** matrix visual. Rows `agent_verdict`,
   columns `reference_verdict`, values `case_runs`. Turn on conditional colors for `case_runs`.
4. **Chart 3, "Flaky cases":** table of `case_reliability` filtered to `reliability` = flaky or always fails,
   columns `case_id`, `name`, `pass_rate`.
5. **Cards:** `hallucinated_ids` and `unverified_citations` (Sum) from `ai_quality`; `rows_rejected` from
   `pipeline_health` (filter `metric`).
6. Add a text box under the title: "Reference verdict = label written by the test author, not an analyst decision.
   One model (Gemini 2.5 Flash); groups compare prompt/retrieval changes."
7. Save as `powerbi/ai_triage_quality.pbix`, then **File > Export > Export to PDF** for a screenshot to put in the README.
