# Demo day checklist (self-service)

Everything was stopped after the last rehearsal: CAI worker, Console and the CDE Spark session. The data is at the
clean baseline. The Mistral agents and workflows stay registered in Studio; they cost nothing while idle.

The Mac commands below assume:
```bash
cd /tmp/mp-cde   # your local clone (folder name unchanged by the repo rename)
PY=/tmp/cde_connect_env/bin/python
```

---

## ☐ T–60 min: start up (about 5 minutes of work)

Start an hour early: the CDE compute is shared, and a new Spark session can queue when it's busy. Once the
session is running it's yours for 4 hours, so don't run `reset`, `setup_project.py` or `down` after the 🟢 GO.

| # | Where | Do | Expect |
|---|---|---|---|
| 1 | Mac | Power adapter on, notifications off (Focus mode) | |
| 2 | **CAI** → project `healthcare_claims_fraud` → **Jobs** | Click **Run** on `hc-fraud-workflow-worker` | The run shows *Running*. Ready in about 1 minute; it stops by itself after 12 h |
| 3 | Mac terminal | `git pull` | Already up to date, or new code |
| 4 | Mac terminal | `$PY demo/demo.py up` | `[up] Console started → http://127.0.0.1:8501` |
| 5 | Mac terminal | `$PY demo/demo.py preflight` | The first run creates the Spark session (1–2 min; longer if the compute is busy). It ends with **🟢 GO** |
| 6 | Browser | Open http://127.0.0.1:8501 | The header shows **1,604 flagged · $2,339,746 · 681 high risk · 0 reviewed** |
| 7 | Browser | Open Mistral Studio → **Workflows** → `hc-fraud-prepayment-investigation` | |
| 8 | Browser | Open Mistral Studio → **Agents** → `HC Fraud - Triage Lead` (optional) | |
| 9 | Browser (talk-track steps 2–4) | CDE → **Resources** → `hc_fraud_pipeline`; CDE → **Job Runs** with a completed `hc_fraud_load` and `hc_fraud_reset`; Hue / Data Explorer with [trino_demo_queries.sql](trino_demo_queries.sql) | Show completed runs; don't run CDE jobs live |

**If preflight is not 🟢 GO:**

| ❌ line | Fix |
|---|---|
| Workflow worker on deployment hc-fraud-cai | Step 2 not done or still starting: wait 1 minute and re-run preflight |
| Baseline claims / Flagged cases / explanations / Decisions | `$PY demo/demo.py reset` (~2 min), or CDE → Jobs → `hc_fraud_reset` → Run, then preflight again |
| Console | `$PY demo/demo.py up`, then reload the browser tab |
| CDE compute free | Another job is running. Wait, or look in the CDE UI → Job Runs |
| Spark Connect session / lakehouse errors | Re-run preflight (it creates a session). Session stuck in STARTING for more than 10 min? CDE → Job Runs: other users' jobs fill the shared compute. Ask the CDE admin |
| Dashboard stuck on "Connecting…" | `$PY demo/demo.py up`, then reload the tab |

## ☐ T–5 min: last check

- [ ] `$PY demo/demo.py preflight` → 🟢 GO
- [ ] The Console is on the **header / Overview**, and **🔁 Agent workflow** is set to **New claims = 200, Providers = 3**
- [ ] The browser tabs are in order: Console, Studio Workflows, Studio Agent

---

## ☐ The demo (about 16 minutes): full script in [DEMO_TALK_TRACK.md](DEMO_TALK_TRACK.md)

| # | Time | Screen | Do |
|---|---|---|---|
| 1 | 0:00 | Console header | The hook: DOJ 2026, $6.5B, pay-and-chase |
| 2 | 1:00 | Anywhere Cloud console | Hybrid · modular · sovereign · zero-copy |
| 3 | 2:30 | Maui | Agents run the platform; nothing changes until you approve |
| 4 | 3:00 | CDE | Completed `hc_fraud_load` + `hc_fraud_full` runs: Bronze → Silver → Gold |
| 5 | 4:30 | **📋 Case queue** | 1,604 cases, $2.3M, 681 high risk |
| 6 | 5:30 | **C05977** → **🔎 Claim detail** | 100 days after death, 2.6× peer price; Spark decides, Mistral explains |
| 7 | 6:30 | **🤖 Investigator agent** | *"Which 3 providers look most suspicious…"* + tool-call panel |
| **8** | **7:30** | **🔁 Agent workflow** | **▶ Run workflow** |
| 9 | 8:00 | **💬 Ask the data** | *"Total flagged amount per state, highest first"* |
| 10 | 10:00 | **🔁 Agent workflow** | Phases, 3 case cards, a referral memo |
| **11** | **12:00** | Each case | **✅ Approve referral** |
| 12 | 12:30 | **📈 Executive brief** → 🔄 → **🗂️ Review log** | Audit trail, KPIs moved |
| 13 | 15:00 | Console header | Wrap-up |

Short version (about 12 min): skip steps 2–4, and click Run workflow at about 4:00.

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
| 1 | Mac terminal | `$PY demo/demo.py reset` (~2 min), or CDE → Jobs → `hc_fraud_reset` → Run: back to the clean baseline for next time |
| 2 | Mac terminal | `$PY demo/demo.py down`: stops the Console and cancels the CDE Spark session, which frees the shared compute |
| 3 | **CAI** → `healthcare_claims_fraud` → **Jobs** → `hc-fraud-workflow-worker` | Open the running run → **Stop** |

Everything can also run from a CAI session terminal: `python demo/demo.py reset | preflight`. The Console line shows
⚠️ there, which is fine. Full rebuild from the CSVs: [RESET_AND_RUN.md](RESET_AND_RUN.md).
