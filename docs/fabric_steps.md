# Run the pipeline on Fabric (click by click)

Needs: a Fabric workspace on a running F2 capacity, and a lakehouse in it. Resume the capacity in the Azure portal first.
**Pause it again when you finish.**

1. Open the lakehouse. In the **Files** section, click **...** > **Upload** > **Upload folder**. Upload the `code` folder
   (it contains `medallion`) and the `data` folder from `fabric_upload/`. Check that Files now shows `code` and `data`.
2. In the workspace, click **Import** > **Notebook** > **From this computer**. Select the three `.ipynb` files in `notebooks/`.
3. Open `01_bronze`. In the left panel click **Lakehouses** > **Add** > **Existing lakehouse**, pick yours, and set it as the default.
   Do this once in each notebook.
4. Click **Run all**. Expected: the first cell prints `format: delta | example table name: bronze_raw_alerts`.
   The check cell prints **65** raw alerts. Run the load cell a second time: every batch should write **0** rows.
5. Open `02_silver_incidents` and run all. Expected: valid 59, rejected 5, incidents 54.
6. Open `03_gold` and run all. Expected: `ai_quality` 14 rows, `verdict_matrix` 8, `case_reliability` 47.
7. In the lakehouse, click **Tables** and refresh: you should see bronze_, silver_ and gold_ tables.
8. **Pause the capacity.**

If a step errors, copy the red error text exactly. Common ones: the lakehouse is not attached (step 3), or the upload folder
was nested one level too deep (the path must be Files/code/medallion/bronze.py).

## What happened on the first real run (28 Dec 2026)

- Everything passed with the expected numbers. Bronze took about 1.5 minutes, silver about 2 minutes, gold about 1.7 minutes.
- **Browser crash.** The Fabric notebook page crashed once (sad-face page). The data was already written, so re-running was safe.
- **TooManyRequestsForCapacity.** An F2 has little Spark compute. After the crash an old session was still alive and the next
  notebook could not start. Fixed by stopping the old session (Monitor, or Run > Stop session) and keeping one session at a time.
- **Billing.** The capacity bills while running. Pause it when done, and set a phone alarm when you resume it.

## Re-running after the security hardening

1. Resume the capacity (Azure portal, socfabric, Start). Set a phone alarm for 30 minutes.
2. In the lakehouse, Files, code, medallion: upload `silver.py`, `gold.py` and the new `integrity.py` from
   `fabric_upload/code/medallion/` (replace the two old files).
3. Files, data, reference: upload `attack_techniques.manifest.json`.
4. Run `02_silver_incidents`, then `03_gold`. Bronze does not need to run again.
5. Expected: silver security_alerts 59, rejected_alerts 5, incidents 54 (same as before). `gold_pipeline_health` has
   10 rows (new metric `alerts_injection_suspected` = 3).
6. Stop the session, pause the capacity, screenshot the results.

The ATT&CK manifest check is only in the local runner (`scripts/run_local.py`), not in the notebooks.
