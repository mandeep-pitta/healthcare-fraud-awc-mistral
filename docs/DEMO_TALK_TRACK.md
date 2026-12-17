# Talk track: catching health care fraud before payment

**Cloudera Anywhere Cloud + Mistral AI · about 16 minutes + Q&A**

Follow the steps in order. For each step:
- **Screen** is where you are.
- **Click** is what to do.
- **Say** is the script. Use your own words; land the **bold** phrases.

Background facts, Q&A and fixes are in the appendix at the end. Start-up and shutdown are in
[DEMO_DAY_CHECKLIST.md](DEMO_DAY_CHECKLIST.md).

| # | Step | Time | Screen |
|---|---|---|---|
| 1 | The hook | 0:00 | Console header |
| 2 | Cloudera Anywhere Cloud | 1:00 | Anywhere Cloud console |
| 3 | Cloudera Maui | 2:30 | Maui |
| 4 | Loading the data with Spark (+ Trino) | 3:00 | CDE, then Hue (Trino) |
| 5 | The fraud picture | 4:30 | Console: KPIs + Case queue |
| 6 | One case, no black box | 5:30 | Console: Claim detail |
| 7 | The investigator agent | 6:30 | Console: Investigator agent |
| 8 | **▶ Start the workflow** | **7:30** | Console: Agent workflow |
| 9 | Ask the data | 8:00 | Console: Ask the data |
| 10 | The agent team at work | 10:00 | Console: Agent workflow |
| 11 | **✅ The human decision** | **12:00** | Console: Agent workflow |
| 12 | Close the loop (+ Trino audit) | 12:30 | Console: Brief + Review log, then Hue (Trino) |
| 13 | Wrap-up | 15:00 | Console header |

**Short version (about 12 min):** skip steps 2–4 and say step 2's first paragraph after the hook. Click Run workflow
at about 4:00.

---

## Before you start

**Have these tabs open, in this order:**
1. **Console:** http://127.0.0.1:8501 (on the header)
2. **Anywhere Cloud console:** the services home, and Maui (if enabled)
3. **CDE:** Resources → `hc_fraud_pipeline`, then **Job Runs** (completed `hc_fraud_load`, and `hc_fraud_reset` or `hc_fraud_full`)
4. **Mistral Studio:** Workflows → `hc-fraud-prepayment-investigation`
5. **Hue / Data Explorer (Trino):** with [trino_demo_queries.sql](trino_demo_queries.sql) pasted in, queries 1 and 5 ready

**In the Console, set Agent workflow** to *New claims = 200, Providers = 3*.

**Don't run CDE jobs live.** The Console's Spark session blocks batch jobs, and `hc_fraud_reset` / `hc_fraud_full` reset the data. Show
completed runs only.

---
# Talk track: catching health care fraud before payment
## Step 1 · The hook `0:00 – 1:00`

**Screen:** Console header. Don't click anything yet.

**Say:**
> "In June, the Department of Justice charged **455 people, including 90 doctors**, in **over $6.5 billion** of
> alleged false health care claims: wound care, telemedicine, genetic testing, unnecessary tests. And that's only
> what was caught. Industry estimates put fraud at **3% or more of all health spending**.
>
> Most of it is found **after the money has gone out**: pay first, chase later.
>
> Today I'll show you the opposite: **catching fraud before payment**, in about three minutes per batch of claims,
> with a human making the final call."

---

## Step 2 · Cloudera Anywhere Cloud `1:00 – 2:30`

**Screen:** Anywhere Cloud console, services home.

**Say:**
> "To do that on patient data, you need three things: all the data in one place **without copying PHI around**,
> analytics and AI that run **where the data is**, and a **human in control**.
>
> That's what **Cloudera Anywhere Cloud** gives us. It's a modular hybrid data and AI platform:
> - **Hybrid by default:** public cloud, sovereign cloud, your data center, even air-gapped.
> - **Modular:** we turned on only what we need. Data Engineering for Spark, the Lakehouse Engine for SQL, Cloudera
>   AI, and **Mistral AI, which runs as a service on the platform**.
> - **Sovereign:** **PHI and models stay under your control**, with PII masking and audit lineage.
>
> And it's **zero-copy**: every engine reads the **same open Iceberg tables** in place."

**Click:** point at the services on screen as you name them.

---

## Step 3 · Cloudera Maui `2:30 – 3:00`

**Screen:** Maui. If it isn't enabled, stay on the services home.

**Say:**
> "You don't run this by hand. **Cloudera Maui** is the platform's multi-agent interface: you ask in plain language,
> and agents do the setup and operations. They **only see what you're allowed to see**, and **nothing changes until
> you approve it**.
>
> Remember that principle: you'll see it again in our fraud workflow. **Maui runs the platform; Mistral agents work
> the fraud case.**"

**Click (optional):** ask Maui one **read-only** question that you've rehearsed. Never ask it to change anything
live.

---

## Step 4 · Loading the data with Spark `3:00 – 4:30`

**Screen:** CDE → Resources → `hc_fraud_pipeline`.

**Say:**
> "It starts like a real project: raw files. **10,000 claims, 2,000 patients, 200 providers**, sitting next to the
> Spark code."

**Click:** CDE → Job Runs → the completed **`hc_fraud_load`** run → Logs. Point at `[check] OK claims_10k:
actual=10000`.

**Say:**
> "A Spark job on **Cloudera Data Engineering** loads them into **Bronze** Iceberg tables. Every job checks its own
> output, so a bad load stops here."

**Click:** the completed **`hc_fraud_reset`** (or `hc_fraud_full`) run. It shows the same Silver and Gold checks.

**Say:**
> "The next job builds **Silver**, cleaned and typed, and **Gold**, where **four fraud rules** run: phantom billing,
> duplicate claims, upcoding and unnecessary procedures. Iceberg tables are **versioned and auditable**, and new
> claims are **merged in**, not reloaded."

**Click:** **Hue / Data Explorer** → run **query 1** from [trino_demo_queries.sql](trino_demo_queries.sql) (fraud by
scheme).

**Say:**
> "And here's the same Gold table from **Trino**, on the **Lakehouse Engine**. Spark wrote it; Trino reads it **in
> place**. **No copy, no export.** Any Iceberg engine, any BI tool, the same governed data."

**Then:** *"Now let's look at it the way an investigator would."* → back to the Console.

---

## Step 5 · The fraud picture `4:30 – 5:30`

**Screen:** Console header, then **📋 Case queue**.

**Say:**
> "Out of 10,000 claims, the rules flagged **1,604, worth $2.3 million**, and **681 are high risk**. These are
> **rules, not guesses**: every flag can be explained to an auditor or a provider."

**Click:** **📋 Case queue**. It opens on HIGH risk, OPEN cases.

**Say:**
> "This is the investigators' queue, sorted by risk, with a recommended action on every case."

---

## Step 6 · One case, no black box `5:30 – 6:30`

**Click:** **C05977** → **🔎 Claim detail** → expand the **evidence**.

**Say:**
> "This claim was billed **100 days after the patient died**, at **2.6 times the peer price**: classic phantom
> billing.
>
> **Spark decided the risk score**, from the evidence. **Mistral only wrote the explanation**, from that same
> evidence. The AI doesn't decide what fraud is. **No black box.**"

---

## Step 7 · The investigator agent `6:30 – 7:30`

**Click:** **🤖 Investigator agent** → *Mistral Investigator · lakehouse connector* → ask:
> *Which 3 providers look most suspicious compared with their specialty peers, and why?*

**Click:** while it answers, open the **🔧 tool-call panel**.

**Say:**
> "This agent runs on Mistral and **holds no copy of the data**. It writes SQL against the same Iceberg tables
> through the **Lakehouse Engine**, **read-only**. Here is every query it ran. You can check every answer."

---

## Step 8 · ▶ Start the workflow `7:30 – 8:00` ⏱

**Click:** **🔁 Agent workflow** → **▶ Run workflow** (200 claims, 3 providers).

**Say:**
> "**200 new claims just arrived.** This starts a **Mistral Workflow**: durable, step by step. Its worker runs in
> **Cloudera AI**, next to the data. It needs about three minutes, so while it works…"

**Click (optional, 20 s):** Studio tab → the new execution and its child runs. *"…every step is recorded on the
Mistral side, too."*

---

## Step 9 · Ask the data `8:00 – 10:00`

**Click:** **💬 Ask the data** → ask:
> *Total flagged amount per state, highest first*

**Say:**
> "For analysts who don't write SQL: a text-to-SQL model on **Cloudera AI Inference**, our own endpoint. A
> **read-only guard** checks the SQL before it runs, and it always shows you the SQL."

**Click (if time):** ask a second question from the examples list.

---

## Step 10 · The agent team at work `10:00 – 12:00`

**Click:** **🔁 Agent workflow**. Walk through the phases from top to bottom.

**Say**, pointing at each part:
> "While we talked, a **team of Mistral agents** did an SIU analyst's work:
> - **Ingest:** CDE merged the 200 claims, and the rules ran again.
> - **Triage:** the **Triage Lead** built the **pre-payment queue**, the dollars to hold back.
> - **Three Provider Investigators ran in parallel**, each comparing a provider with their specialty peers.
> - A **Referral Writer** drafted each memo, and a **Compliance Reviewer** checked it against the facts. If there
>   is a material issue, the writer fixes it. **The agents check their own work.**"

**Click:** open one case's **Referral memo**.

**Say:**
> "Every number here comes from the evidence, and the reviewer verified it."

> If a card shows **ISSUES → PASS**: *"Here the reviewer caught something and the writer fixed it, live."*

---

## Step 11 · ✅ The human decision `12:00 – 12:30` ⏱

**Screen:** the banner **⏸ waiting for an SIU decision**.

**Click:** **✅ Approve referral** on each case. Optionally use **📄 Request info** on one of them, to show the choice.

**Say:**
> "The workflow stopped and waited for me. **Nothing reaches the SIU without a human decision**, the same principle
> as Maui. Every decision is recorded: who, when and why."

---

## Step 12 · Close the loop `12:30 – 15:00`

**Click:** watch the phases: *recording decisions* → *executive brief* → *completed*. Open **📈 Executive brief**.

**Say:**
> "The decisions are written back to Iceberg as an **audit trail**, and leadership gets a one-page brief: dollars
> **held before payment**, versus providers **referred to the SIU**."

**Click:** **🔄 Refresh** in the sidebar → the KPIs moved → **🗂️ Review log**.

**Say:**
> "The lakehouse is updated, every engine sees it at once, and the audit trail shows **who approved what**."

**Click:** **Hue / Data Explorer** → run **query 5** (the decisions you just made), then **query 6** (Iceberg
snapshots).

**Say:**
> "Same audit trail from Trino: the decisions you just saw me make, seconds ago. And every change to the claims is
> an **Iceberg snapshot**, so an auditor can see exactly what the data looked like at any point in time."

---

## Step 13 · Wrap-up `15:00 – 16:00`

**Screen:** Console header.

**Say:**
> "So:
> - **one governed lakehouse** on Cloudera Anywhere Cloud, with **zero copies of PHI**,
> - **Spark for the facts and rules**, auditable,
> - **Mistral agents** for reasoning and language, in parallel and checking their own work,
> - and **a human who approves** every referral.
>
> Fraud review moves **before payment**, and the next scheme in the next DOJ headline is **one more rule** in the
> same pipeline.
>
> What would you want to see on your own claims data?"

---

# Appendix

## A. Facts and sources

| Fact | Source |
|---|---|
| June 23, 2026 National Health Care Fraud Takedown: **455 defendants** (90 doctors and licensed professionals), **over $6.5B** in alleged false claims. Schemes include wound-care allografts (one case over $4B), a $1.2B telemedicine/DME scheme, genetic testing, Medicaid fraud (295 defendants), hospice, and unnecessary cardiovascular testing | U.S. DOJ press release, June 2026 |
| Health care fraud costs "tens of billions of dollars each year"; a conservative **3% of total health care spending** | NHCAA |
| Anywhere Cloud: "Hybrid by default · Modular by design · Sovereign by deployment"; zero-copy on open Iceberg; Mistral AI as a platform service | cloudera.com, Anywhere Cloud product page |
| Maui: "the multi-agent interface"; "only sees what you're allowed to see"; "Nothing changes until you approve it" | cloudera.com, Anywhere Cloud product page |

## B. The four schemes in the demo

| Real-world scheme | Rule in the gold job | Example |
|---|---|---|
| Phantom billing (services "never provided") | Claim date after the date of death | C05977 |
| Duplicate billing | Same patient, provider, date, dx, procedure and amount | Case queue → *Duplicate Claims* |
| Upcoding | dx + procedure pair marked Upcoding | 99215 for E78.2 (high cholesterol) |
| Medically unnecessary services | dx + procedure pair marked Unnecessary | 73721 knee MRI for R51 headache |

**If asked about other DOJ schemes, each one is one more Spark rule:**

| Scheme | Rule idea |
|---|---|
| Telemedicine + DME | DME with no in-person visit |
| Genetic testing | Test codes without a matching diagnosis |
| Wound care | Allograft units far above peers |
| Hospice | Long stays with live discharge |

## C. Q&A

| Question | Answer |
|---|---|
| Does the AI decide what's fraud? | No. Spark rules and scores decide, Mistral explains and drafts, and a human approves. |
| Does PHI leave our environment? | No. Mistral runs as a service on the platform, and the agents query Iceberg in place, read-only. |
| Can the AI write to our tables? | No. Agent SQL is read-only. The only writes are the human decisions. |
| What if the AI makes a number up? | The Compliance Reviewer checks every memo against the evidence. Material issues go back to the writer. |
| Maui vs the Mistral agents? | Maui runs the platform (setup, operations). The Mistral agents work the fraud cases. Both follow your access rules and wait for approval. |
| Where can Anywhere Cloud run? | Public cloud, sovereign cloud, your data center, air-gapped, and workloads can move between them. |
| Which model? | Mistral Medium 3.5; text-to-SQL on Cloudera AI Inference. Both can be swapped. |
| How long does a run take? | About 3 minutes for 200 claims and 3 parallel investigations, plus the human decision. |
| What if a step fails? | Mistral Workflows is durable: steps retry, and every step is recorded. |
| Real-time? | This demo runs on demand. The same jobs run on a schedule or on arrival (CDE, Airflow). |
| Can other tools read the tables? | Yes. They are open Iceberg tables: Trino, CDV, Spark and any Iceberg engine, with no copy. |
| How does it scale? | Spark on CDE scales with the data, and the investigations run as parallel child workflows. |

## D. If something goes wrong

| Situation | Say | Do |
|---|---|---|
| The workflow is slow on "ingesting" | *"It's sharing the cluster with other jobs, like production."* | Keep going with step 9. If it's still stuck at step 10, pick the **previous completed run** in the *Run* selector |
| Console error banner | *"Let me reconnect to the lakehouse."* | 🔄 in the sidebar. If that doesn't help: `demo.py up` and reload the tab |
| The connector agent errors | *"Let me use the built-in agent."* | Switch to **Built-in agent · Spark tools** |
| Approve seems to do nothing | *"That's a signal to the workflow; let's refresh."* | 🔄 |
| Maui isn't available | Say step 3 over the services home | Skip the live question |
| Nobody approves within 30 minutes | *"By design, cases default to 'needs info'."* | Nothing |

## E. Trino queries

All of them are in [trino_demo_queries.sql](trino_demo_queries.sql), ready to paste into Hue / Data Explorer.
Catalog `harmonycatalog`, schema `healthcare`.

| # | Shows | Where in the demo |
|---|---|---|
| 1 | Fraud by scheme: cases and dollars | Step 4 |
| 2 | Top 5 providers by flagged dollars | If asked; matches step 7's agent answer |
| 3 | C05977: rule + risk score + Mistral explanation in one row | If asked, after step 6 |
| 4 | Dollars by risk level and recommended action | If asked |
| 5 | The decisions just made (audit trail) | Step 12 |
| 6 | Iceberg snapshots of `silver_claims` (time travel) | Step 12 |

The Mistral agent in step 7 uses the same Trino engine, through the CLE connector.

