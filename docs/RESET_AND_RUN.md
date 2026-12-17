# Reset to a full working demo, step by step

## A. Rebuild the data (CAI session terminal, project created from this repo, Python 3.14)

1. **Get the latest code:** `git pull`
2. **Reset**, as deep as needed:

   | Situation | Command | Time |
   |---|---|---|
   | Normal reset after a demo: back to 10,000 claims, test claims and decisions removed | `python demo/demo.py reset` | ~3–15 min |
   | Full rebuild from the CSVs: tables missing, broken or changed | `python cai/setup_project.py --load-data`, then `python demo/demo.py reset` | ~25 min |

   - **`reset` runs these steps:**
     1. Cancels the Spark session (a live session blocks CDE batch jobs).
     2. Runs the CDE job `hc_fraud_full` (silver, gold, rules).
     3. Clears `fraud_case_reviews` and `fraud_workflow_runs`.
     4. Refreshes only the changed Mistral explanations.
     5. Restarts a running Console.
   - **The full rebuild also** redeploys the CDE jobs, reloads the raw CSV tables, updates the 6 Mistral agents and the
     CAI jobs, and starts the worker if none is running.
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
8. **Run the demo:** see [DEMO_RUNBOOK.md](DEMO_RUNBOOK.md). Click **▶ Run workflow** at minute 4, and **✅ Approve**
   around minute 9.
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

`stg_*` and `*_trial` tables are scratch tables written by the jobs.

## If something goes wrong

| Symptom | Fix |
|---|---|
| Console errors | Click 🔄 in the sidebar. If that doesn't help, run `python demo/demo.py up` and reload the tab |
| Preflight: no worker | CAI → Jobs → **Run** `hc-fraud-workflow-worker` |
| Workflow stuck in "ingesting" > 3 min | Keep presenting. If still stuck, pick the previous completed run in the *Run* selector |
