# Reset to a full working demo, step by step

## A. Rebuild the data (CAI session terminal, project created from this repo, Python 3.14)

1. **Get the latest code:** `git pull`
2. **Reset.** Pick the way that suits you; all three do the same thing:

   | Where | How | Time |
   |---|---|---|
   | **CDE UI** (no CAI, no laptop) | CDE → **Sessions** → cancel any `hc-fraud-cai-…` session, then **Jobs → `hc_fraud_reset` → Run** | ~2 min |
   | Laptop or CAI terminal | `python demo/demo.py reset` (cancels the session, runs `hc_fraud_reset`, restarts a running Console) | ~2 min |
   | Full rebuild from the CSVs | `python cai/setup_project.py --load-data`, then reset as above | ~25 min |

   **`hc_fraud_reset` does this, Spark only, with no LLM calls:**
   1. Rebuilds Silver, Gold and the evidence from Bronze.
   2. Restores the Mistral explanations from `fraud_llm_analysis_baseline`.
   3. Clears `fraud_case_reviews` and `fraud_workflow_runs`, which hold the investigator and agent-workflow
      decisions.
   4. Drops the `stg_*` scratch tables.
   5. Writes a marker to `demo_resets`, so the Console's **Agent workflow** tab hides runs started before the reset.
      Studio keeps their history.

   **After a reset from the CDE UI:** click **🔄 Refresh data** in the Console. It creates a new Spark session
   (1–2 minutes). If it stays on "Connecting…" for more than about 3 minutes, run `python demo/demo.py up` and
   reload the tab.

   **The snapshot** `fraud_llm_analysis_baseline` is created by the setup, or once by hand on clean data:
   `python cde_jobs/hc_fraud_pipeline.py --connect cai --step snapshot`. It refuses if the counts aren't the
   baseline. Without it, the reset only removes the test claims' explanations, and `demo.py reset --llm` re-asks
   Mistral for them.
3. **Make sure the worker runs:** CAI → **Jobs** → `hc-fraud-workflow-worker` should show a *Running* run. If it
   doesn't, click **Run**. It's ready in about 1 minute and runs for 12 hours.
4. **Check:** `python demo/demo.py preflight` should show 🟢 GO. Inside CAI the Console line is ⚠️ (informational).

## B. Present (the machine with the browser)

5. **Start a fresh Console:**
   ```bash
   git pull
   python demo/demo.py up          # always a fresh Console process → http://127.0.0.1:8501
   python demo/demo.py preflight   # 🟢 GO, with Console ✅
   ```
6. **Open these tabs:**
   1. The Console (reload it after `up`)
   2. Mistral Studio → Workflows → `hc-fraud-prepayment-investigation`
   3. Mistral Studio → Agents → `HC Fraud - Triage Lead`
7. **Check the baseline in the Console header:** 1,604 flagged cases · $2,339,746 · 681 high risk · 0 reviewed.
8. **Run the demo:** see [DEMO_TALK_TRACK.md](DEMO_TALK_TRACK.md). Click **▶ Run workflow** at step 8 (about 7:30),
   and **✅ Approve** at step 11 (about 12:00).
9. **Afterwards:** `python demo/demo.py reset`, so it's ready for the next demo.

## Tables (schema `healthcare`; `harmony_catalog` in Spark, `harmonycatalog` in Trino and CDV)

| Layer | Table | Written by | Baseline |
|---|---|---|---|
| Raw | `patients_10k`, `providers_10k`, `claims_10k` | `hc_fraud_load` (CSVs) | 10,000 claims |
| Silver | `silver_patients`, `silver_providers`, `silver_claims` (+ `silver_claims_rejects`) | `hc_fraud_silver` | 2,000 / 200 / 10,000 |
| Gold | `gold_fraud_detection`: every claim with patient, provider and rule results | `hc_fraud_gold` | 10,000 |
| Gold | `gold_fraud_cases`: flagged claims (Console + CDV) | `hc_fraud_gold` | 1,604 · $2,339,746 |
| Explain | `fraud_explanations`: rule evidence for each case | `hc_fraud_explain` | 1,604 |
| LLM | `fraud_llm_analysis`: Spark risk score + Mistral explanation | `hc_fraud_llm.py --hybrid` | 1,604 ok |
| App | `fraud_case_reviews`: decisions (audit trail) | Console / workflow approvals | 0 after reset |
| App | `fraud_workflow_runs`: one report per workflow run | the workflow's record step | 0 after reset |
| App | `demo_resets`: one row per reset (hides older workflow runs in the Console) | `hc_fraud_reset` | |
| LLM | `fraud_llm_analysis_baseline`: saved baseline explanations | `--step snapshot` | 1,604 |

`stg_*` and `*_trial` tables are scratch tables written by the jobs.

## If something goes wrong

| Symptom | Fix |
|---|---|
| Console errors | Click 🔄 in the sidebar. If that doesn't help, run `python demo/demo.py up` and reload the tab |
| Preflight: no worker | CAI → Jobs → **Run** `hc-fraud-workflow-worker` |
| Workflow stuck in "ingesting" > 3 min | Keep presenting. If still stuck, pick the previous completed run in the *Run* selector |
