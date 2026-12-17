# Demo day checklist (self-service)

Everything was stopped after the last rehearsal: CAI worker, Console and the CDE Spark session. The data is at the
clean baseline. The Mistral agents and workflows stay registered in Studio; they cost nothing while idle.

The Mac commands below assume:
```bash
cd /tmp/mp-cde   # your local clone (folder name unchanged by the repo rename)
PY=/tmp/cde_connect_env/bin/python
```

---

## ☐ T–30 min: start up (about 5 minutes)

| # | Where | Do | Expect |
|---|---|---|---|
| 1 | Mac | Power adapter on, notifications off (Focus mode) | |
| 2 | **CAI** → project `healthcare_claims_fraud` → **Jobs** | Click **Run** on `hc-fraud-workflow-worker` | The run shows *Running*. Ready in about 1 minute; it stops by itself after 12 h |
| 3 | Mac terminal | `git pull` | Already up to date, or new code |
| 4 | Mac terminal | `$PY demo/demo.py up` | `[up] Console started → http://127.0.0.1:8501` |
| 5 | Mac terminal | `$PY demo/demo.py preflight` | The first run creates the Spark session (1–2 min). It ends with **🟢 GO** |
| 6 | Browser | Open http://127.0.0.1:8501 | The header shows **1,604 flagged · $2,339,746 · 681 high risk · 0 reviewed** |
| 7 | Browser | Open Mistral Studio → **Workflows** → `hc-fraud-prepayment-investigation` | |
| 8 | Browser | Open Mistral Studio → **Agents** → `HC Fraud - Triage Lead` (optional) | |
| 9 | Browser (only with Part 1 of the talk track) | CDE → **Resources** → `hc_fraud_pipeline`; CDE → **Job Runs** with a completed `hc_fraud_load` and `hc_fraud_full`; Hue with the check query | Show completed runs; don't run CDE jobs live |

**If preflight is not 🟢 GO:**

| ❌ line | Fix |
|---|---|
| Workflow worker on deployment hc-fraud-cai | Step 2 not done or still starting: wait 1 minute and re-run preflight |
| Baseline claims / Flagged cases / explanations / Decisions | `$PY demo/demo.py reset` (3–15 min), then preflight again |
| Console | `$PY demo/demo.py up`, then reload the browser tab |
| CDE compute free | Another job is running. Wait, or look in the CDE UI → Job Runs |
| Spark Connect session / lakehouse errors | Re-run preflight (it creates a session). Still failing? Check the CDE UI → Sessions |

## ☐ T–5 min: last check

- [ ] `$PY demo/demo.py preflight` → 🟢 GO
- [ ] The Console is on the **header / Overview**, and **🔁 Agent workflow** is set to **New claims = 200, Providers = 3**
- [ ] The browser tabs are in order: Console, Studio Workflows, Studio Agent

---

## ☐ The demo (15 minutes): full script in [DEMO_RUNBOOK.md](DEMO_RUNBOOK.md)

| Min | Screen | Do |
|---|---|---|
| 0:00 | Console header | KPIs: 1,604 suspicious claims, $2.3M, 10,000 claims, 4 Spark rules |
| 1:00 | **📋 Case queue** → **C05977** → **🔎 Claim detail** | Explanation + evidence JSON: "Spark scored it, Mistral explained it" |
| 2:30 | **🤖 Investigator agent** (Mistral connector) | *"Which 3 providers look most suspicious compared with their specialty peers, and why?"* Open the tool-call panel |
| **4:00** | **🔁 Agent workflow** | **▶ Run workflow** |
| 4:30 | Studio Workflows tab | The run and its child runs |
| 5:00 | **💬 Ask the data** | *"Total flagged amount per state, highest first"* |
| 6:30 | **🔁 Agent workflow** | 3 case cards, compliance PASS, "waiting for an SIU decision" |
| 8:00 | A case → **Referral memo** | Every number comes from the evidence |
| **9:00** | Each case | **✅ Approve referral** (or 📄 Request info) |
| 9:30 | **📈 Executive brief** | Holds versus SIU referrals |
| 12:00 | 🔄 Refresh → **🗂️ Review log** | The KPIs moved; your name is in the audit trail |
| 13:00 | Studio Agent tab (optional) | *"build today's queue and investigate the worst provider"* |
| 14:00 | Wrap-up | Governed lakehouse + Mistral agents + human in the loop |

**During the demo, if something goes wrong:**

| Symptom | Do |
|---|---|
| Console error banner / page looks wrong | Click 🔄 in the sidebar. If that doesn't help: `$PY demo/demo.py up` in the terminal, then reload the tab |
| Workflow stays on "ingesting new claims" > 3 min | Keep presenting tabs 2:30–6:00. At 7:00, pick the **previous completed run** in the *Run* selector |
| Approve buttons seem to do nothing | Click 🔄. The decision shows after the refresh |
| Mistral connector agent errors | Switch to **Built-in agent · Spark tools** and ask again |
| Nobody approves within 30 min | The cases default to NEEDS_INFO and the run completes (by design) |

---

## ☐ After the demo: shut down

| # | Where | Do |
|---|---|---|
| 1 | Mac terminal | `$PY demo/demo.py reset` (3–15 min): back to the clean baseline for next time |
| 2 | Mac terminal | `$PY demo/demo.py down`: stops the Console, cancels the CDE Spark session |
| 3 | **CAI** → `healthcare_claims_fraud` → **Jobs** → `hc-fraud-workflow-worker` | Open the running run → **Stop** |

Everything can also run from a CAI session terminal: `python demo/demo.py reset | preflight`. The Console line shows
⚠️ there, which is fine. Full rebuild from the CSVs: [RESET_AND_RUN.md](RESET_AND_RUN.md).
