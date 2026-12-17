# Demo runbook: "SIU command center" on Cloudera Anywhere Cloud + Mistral AI

**Audience:** health-plan payment-integrity, SIU and IT leaders. **Length:** 15 minutes plus Q&A.
**One-line story:** *New claims arrive. Cloudera's lakehouse flags fraud with auditable rules, a team of Mistral
agents investigates in parallel, checks its own work, and waits for a human to approve, all on governed data.*

The trick to a seamless demo: **start the workflow in minute 1.** Its slow parts (the CDE batch job, about 1.5
minutes, and the parallel agents, about 3 minutes) run while you present the other tabs. You come back to it exactly
when it pauses for your approval.

---

## T–30 min: prepare

```bash
cd mp-cde
python demo/demo.py up          # workflow worker + Console → http://127.0.0.1:8501
python demo/demo.py preflight   # every line ✅ (⚠️ is informational) → 🟢 GO
```

If preflight shows data ❌ (claims ≠ 10,000, cases ≠ 1,604, or explanations incomplete), run
`python demo/demo.py reset`. It takes about 15 minutes, so run it the evening before.

Open these browser tabs, in order:
1. **Console:** http://127.0.0.1:8501
2. **Mistral Studio** → Workflows → `hc-fraud-prepayment-investigation`
3. **Mistral Studio** → Agents → `HC Fraud - Triage Lead`
4. **CDE** → Job Runs (optional: the Spark UI of the latest run)
5. Optionally, the **CDV dashboard** on `healthcare.gold_fraud_cases`

Mac: power adapter on, notifications off. `demo.py up` already wraps the worker and Console in `caffeinate`.

## T–5 min: last check

`python demo/demo.py preflight` → 🟢 GO. Leave the Console on **🔁 Agent workflow**, with **New claims = 200**
and **Providers = 3**.

---

## The demo (15 minutes)

| Min | Screen | Do | Say |
|---|---|---|---|
| 0:00 | Console header | Point at the KPIs | "1,604 suspicious claims, $2.3M at risk, out of 10,000, flagged by four auditable Spark rules on Iceberg tables in the Cloudera lakehouse." |
| 1:00 | **🔁 Agent workflow** | Click **▶ Run workflow** | "200 new claims just arrived. This starts a Mistral Workflow: durable, step by step, visible in Mistral Studio. Let it run; we'll come back." |
| 1:30 | Studio tab 2 | Show the execution and its steps | "Same run, seen from the Mistral platform: every step, retry and input is recorded." |
| 2:30 | Console **📋 Case queue** → click a HIGH case, e.g. **C05977** → **🔎 Claim detail** | Read the explanation, open the evidence JSON | "Spark decided the risk score: 100 days after the date of death, 2.6× the peer price. Mistral only wrote the explanation, from this evidence. No black box." |
| 4:00 | **🤖 Investigator agent** → *Mistral Investigator · lakehouse connector* | Ask: *"Which 3 providers look most suspicious compared with their specialty peers, and why?"* Open the 🔧 tool-call panel | "This agent runs on the Mistral platform and holds no copy of the data. It writes Trino SQL against the governed lakehouse through the Cloudera MCP connector, read-only. Here is every query it ran." |
| 6:00 | **💬 Ask the data** | *"Total flagged amount per state, highest first"* | "For analysts: text-to-SQL on Cloudera AI Inference, behind a read-only guard. It always shows the SQL." |
| 7:00 | Back to **🔁 Agent workflow** | The 3 case cards show **compliance v1 → v2 …** and the banner **⏸ waiting for an SIU decision** | "While we talked, the Triage Lead built the pre-payment queue ($ held back), and three Provider Investigators ran in parallel. Each referral was checked by a Compliance Reviewer against the lakehouse; when it found an error, the Writer fixed it." |
| 9:00 | Open one case's **Referral memo** | Read the header and the evidence lines | "Every number in the memo comes from the evidence, and the reviewer verified it. We gave the agents a shared metrics contract, the same way you would align human analysts." |
| 10:00 | Click **✅ Approve referral** (PASS cases) / **📄 Request info** (ISSUES cases) | | "The workflow stopped and waited for a person. Nothing reaches the SIU without a human decision, and every decision is recorded, with who made it." |
| 10:30 | Watch the phases: *recording decisions → writing executive brief → completed* | Open **📈 Executive brief** | "The decisions are written back to Iceberg as an audit trail, and leadership gets a one-page brief." |
| 12:00 | Console header (refresh 🔄) / **🗂️ Review log** | The KPIs moved; your name is in the log | "The lakehouse is updated, the dashboard reflects it, and the audit trail shows who approved what." |
| 13:00 | Studio tab 3 (Triage Lead) | Optional: type *"build today's queue and investigate the worst provider"* | "The same agents are available to business users in Mistral's own chat, with handoffs down the chain." |
| 14:00 | Wrap-up | | "One governed lakehouse. Spark for facts and rules, Mistral agents for reasoning and language, a durable workflow with a human in the loop. Every answer traceable to SQL and evidence." |

## Proof points to quote

| What | Measured |
|---|---|
| Rules on 10k claims | 1,604 flagged, $2,339,746 |
| Mistral explanations | 1,604/1,604 ok, 0 retries |
| Workflow, end to end | about 6 minutes of machine time plus the human decision; 3 investigations in parallel |
| Ingest (CDE) / explain / triage | about 95 s / 105 s / 23 s |
| Everything the agents do | read-only SQL through the CLE connector; writes only via the approval step |

---

## If something goes wrong

| Symptom | Fallback, without leaving the story |
|---|---|
| The workflow sits in **"ingesting new claims (CDE)"** for more than 3 minutes (CDE capacity) | Keep presenting tabs 2:30–6:00. If it is still stuck at 7:00: in **🔁 Agent workflow**, pick the **previous completed run** in the *Run* selector and walk through its cards, memos and brief. Studio keeps the full history. Afterwards, `python demo/demo.py down` frees the compute. |
| The approval buttons do nothing | Refresh the page (🔄). The buttons send a signal, and the case changes to "decided" after the next refresh. As a last resort, run from a terminal: `python -c "import sys; sys.path[:0]=['.']; from mistral_workflows import client; client.send_review('<run id>', '<claim>', 'REFERRED_SIU', reviewer='presenter')"` |
| The Mistral connector agent errors | Switch the agent tab to **Built-in agent · Spark tools** (Mistral function calling over our tools) and ask the same question. |
| Lakehouse connection error banner in the Console | Click 🔄. The Console reconnects and creates a new Spark session if needed (about 1 minute). The workflow tab keeps working in the meantime. |
| Nobody approves within 30 minutes | By design the cases default to **NEEDS_INFO** and the run completes. That is a good talking point. |

## After the demo

```bash
python demo/demo.py reset      # optional: back to the clean baseline (about 15 minutes)
python demo/demo.py down       # stop the worker + Console, free the CDE session
```

Rotate the keys that were shared during setup (Mistral, CAI Inference) in their consoles.
