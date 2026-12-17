# Talk track: "SIU command center" on Cloudera + Mistral AI

**Length:** 15 minutes plus Q&A.
**Audience:** payment-integrity, SIU and IT leaders at a health plan.
**Start-up and fixes:** [DEMO_DAY_CHECKLIST.md](DEMO_DAY_CHECKLIST.md).

How to read this file:
- **▶ Do** is what you click.
- **🗣 Say** is the script. Say it in your own words; the bold phrases are the ones to land.
- **👉 Point** is what to show on screen.
- **↪ Bridge** is the transition line to the next scene.

---

## The flow at a glance

```
 P Platform (+3–4 min)        after the hook: Anywhere Cloud → Maui → Spark load (CSV → Bronze/Silver/Gold)
 1 Hook (1 min)               DOJ 2026: $6.5B, 455 charged → pay-and-chase loses money
 2 The lakehouse (1.5 min)    10,000 claims → 4 auditable Spark rules → 1,604 cases
 3 One case (1.5 min)         Spark decides, Mistral explains: no black box
 4 Investigator agent (1.5)   Mistral agent queries governed data, read-only
 5 Start the workflow (0.5)   200 new claims arrive → durable agent workflow    ← minute 4
 6 Ask the data (1.5)         text-to-SQL for analysts (while the workflow runs)
 7 The agent team (2.5)       triage → parallel investigations → self-check
 8 Human in the loop (1)      approve: nothing reaches SIU without a person      ← minute 9
 9 Close the loop (2)         audit trail + executive brief + KPIs moved
10 Wrap-up (1)                one platform, governed, traceable
```

**The one rule:** click **▶ Run workflow** at about minute 4. It needs about 3 minutes to reach the approval
step, and it runs while you show scenes 6 and 7.

---

## The industry hook: why this matters now

Use these facts in Scene 1, and again in the wrap-up. Cite the source if asked.

| Fact | Source |
|---|---|
| Health care fraud costs **"tens of billions of dollars each year"**. A conservative estimate is **3% of total health care spending**, and some agencies estimate **over $300 billion**. | NHCAA, *The Challenge of Health Care Fraud* |
| **June 23, 2026 National Health Care Fraud Takedown:** **455 defendants**, including **90 doctors and licensed professionals**, and **over $6.5 billion in alleged false claims**. | U.S. DOJ press release, June 2026 |
| The schemes named in that takedown: amniotic **wound-care** allografts (one case: over $4 billion billed to Medicare), a **$1.2B telemedicine and DME** scheme, **genetic-testing** schemes, **Medicaid** fraud (295 defendants), opioid diversion, **hospice** fraud, and **unnecessary cardiovascular testing**. | U.S. DOJ press release, June 2026 |

### The four schemes in this demo, and where each shows up

Every scheme in the data maps to a well-known real-world pattern, a rule anyone can explain, and a moment in the
demo. That makes the story easy to follow: **the headline, the rule, the claim, the agent, the human decision.**

| Real-world scheme | What it looks like in claims | Rule in the gold job | Where to show it |
|---|---|---|---|
| **Phantom billing**: services never provided (DOJ: claims for services "never provided") | A claim dated **after the patient's date of death** | `claim_date > date_of_death` | Scene 3: **C05977**, 100 days after death, 2.6× the peer price |
| **Duplicate billing**: the same service billed twice | Same patient, provider, date, diagnosis, procedure and amount | Every copy after the first | Case queue → filter *Fraud type = Duplicate Claims* |
| **Upcoding**: billing a more expensive service than delivered | A high-complexity visit for a routine diagnosis (e.g. **99215 for E78.2**, high cholesterol) | dx + procedure pair marked *Upcoding* | Investigator agent: *"compared with their specialty peers"* |
| **Medically unnecessary services**: the same family as DOJ's "unnecessary cardiovascular testing" and genetic-testing cases | A test that doesn't fit the diagnosis (e.g. **73721 knee MRI for R51 headache**) | dx + procedure pair marked *Unnecessary* | Case queue → *Unnecessary Procedures*; referral memo |

### Why it's seamless in the demo

- **One storyline, no context switching.** The headline schemes are already in the lakehouse as rules. Every screen
  answers the same question: *"would we have paid this claim?"*
- **The 200 new claims in the workflow include new cases of the same schemes.** When you click **▶ Run workflow**, the
  audience sees live claims flagged by rules they already understand.
- **Each step is explainable in one sentence:**
  - Rule: *"after date of death"*.
  - Evidence: *"2.6× peer price"*.
  - Agent: *"compared with the peers in the same specialty"*.
  - Human: *"approve the referral"*.
- **Easy to extend live, if asked.** The DOJ schemes not in the data are each one more Spark rule:

  | Scheme (DOJ 2026) | Rule idea on claims data |
  |---|---|
  | Telemedicine + DME | DME claims with no in-person visit in N days; one prescriber across many states |
  | Genetic testing | Genetic test codes without a matching diagnosis or family history |
  | Wound care / skin substitutes | Allograft units per patient far above specialty peers |
  | Hospice | Long hospice stays with live discharge; patients who aren't terminal |
  | Medicaid fraud | Same rules, on Medicaid claims; billed hours above a 24-hour day |

## Part 1 (+3–4 min): the platform, told through the use case

### Recommended order: use case first, then platform, then proof

| Order | Why |
|---|---|
| **1. Hook:** Scene 1, the full DOJ / pay-and-chase story (1 min) | Business leaders lean in on *their* problem. If you open with platform features, you lose them before the demo starts. |
| **2. Platform, framed by the problem:** P1 + P1b (2–2.5 min) | *"To catch fraud before payment, on PHI, you need three things…"* Each platform principle answers a need you have just raised. |
| **3. Foundation:** P2, the Spark data load (1.5 min) | It shows the platform is real, and bridges into the data the audience will see. |
| **4. Core:** Scene 2 onwards | Name platform features **when they appear on screen** (see the callouts after P2). |

**When to put the platform first instead:** a Cloudera-led platform briefing, or a technical / IT audience that
asked for "the platform overview". Then do P1, P1b and P2 first, and open the core with the hook.

**Timing:** with Part 1 you click **▶ Run workflow** at about minute 7 instead of 4.

**Have these tabs ready** (in addition to the core tabs):
1. CDE → **Resources** → `hc_fraud_pipeline`
2. CDE → **Job Runs**: a completed run of `hc_fraud_load` and one of `hc_fraud_full`
3. Data Explorer / Hue, with the check query from [PREWORK.md](PREWORK.md#4-check-the-result-hue--trino) ready

> ⚠️ **Don't run CDE batch jobs live** (`hc_fraud_load`, `hc_fraud_full`). The Console holds a Spark Connect session,
> and on the shared compute that blocks batch jobs. Also, `hc_fraud_full` resets the data. **Show completed runs**,
> which you have after every `demo.py reset` or setup.

### Scene P1: Cloudera Anywhere Cloud (1.5 min)

**Screen:** the Anywhere Cloud console home, showing the services in the environment.

🗣 Say (bridge from the hook):
> "To catch fraud **before payment**, on patient data, you need three things: all your data in one place without
> copying PHI around, analytics and AI that run **where the data is**, and a human who stays in control."

🗣 Say:
> "Everything you'll see runs on **Cloudera Anywhere Cloud**: Cloudera's **modular hybrid data and AI platform**.
> Three ideas matter for a health plan:
>
> - **Hybrid by default:** the same services run in a public cloud, a sovereign cloud, your own data center, or
>   air-gapped. Workloads can move between them.
> - **Modular by design:** you turn on only the services you need. Today that's Data Engineering for Spark, the
>   Lakehouse Engine for SQL on Iceberg, Cloudera AI, and **Mistral AI, which is now a service on the platform**, so
>   the models and agents run in your environment.
> - **Sovereign by deployment:** **PHI and your models stay under your control**, with PII masking and audit
>   lineage. For claims data, that's the starting point, not a nice-to-have.
>
> And it's **zero-copy**: every engine reads the **same open Apache Iceberg tables in place**. Spark writes them,
> SQL and dashboards read them, and the AI agents query them. No extracts, no copies of patient data."

👉 Point: the services on screen (Data Engineering, Lakehouse Engine, Cloudera AI, Mistral AI, Data Visualization).

↪ Bridge: *"And you don't operate all this by hand."*

### Scene P1b: Cloudera Maui, agents that run the platform (1 min)

**Screen:** Cloudera Maui in the Anywhere Cloud console (if it's enabled in your environment).

🗣 Say:
> "This is **Cloudera Maui**, the platform's **multi-agent interface**. You ask in plain language, and specialized
> agents do the work across Cloudera and partner services: setting up services, provisioning, operations. It even
> works on air-gapped networks.
>
> Two things matter for a regulated business:
> - **Agents that follow your rules:** Maui runs on the Unified Data Fabric, so every agent **only sees what you're
>   allowed to see**, and new services inherit your security policies automatically.
> - **Nothing changes until you approve it.**
>
> Keep that last sentence in mind. You'll see the same principle in our fraud workflow: the agents do the work,
> and a person approves."

▶ Do (optional, only if you've rehearsed it): ask Maui a short, read-only question about the environment, for
example the services or the data engineering jobs that are running. **Try your prompt in rehearsal first, and use
only one you've seen work.** Don't ask Maui to change anything live.

> **The framing to land:** *two layers of agents, one principle.* **Maui runs the platform; the Mistral agents work
> the fraud case.** Both act only within your rules, and both wait for human approval.

> If Maui isn't enabled in your environment, say the two bullets over the console home screen and skip the live
> part.

↪ Bridge: *"Let's see how the claims got into the lakehouse."*

### Scene P2: loading the initial data with Spark (1.5 min)

▶ Do: **CDE → Resources → `hc_fraud_pipeline`**.

👉 Point: the three CSV files in `data/` (2,000 patients, 200 providers, 10,000 claims) and the two Spark scripts.

🗣 Say:
> "The demo starts the way a real project does: raw files. Claims, patients and providers, synthetic but realistic.
> They sit in a CDE resource next to the Spark code that processes them."

▶ Do: **CDE → Jobs**. Show the job list, then open the completed **`hc_fraud_load`** run → **Logs**.

👉 Point: the `[check] OK` lines, e.g. `claims_10k: actual=10000 expected=10000`.

🗣 Say:
> "This Spark job on **Cloudera Data Engineering** loads the files into **Bronze** Iceberg tables, exactly as they
> arrived. Every job checks its own output, so a bad load stops right here and never reaches an investigator."

▶ Do: open the completed **`hc_fraud_full`** run → **Logs** (optionally the **Spark UI**).

🗣 Say:
> "The second job builds the medallion layers:
> - **Silver** is typed and cleaned: dates, amounts and fraud labels normalized, and bad rows rejected into their
>   own table.
> - **Gold** applies the **four fraud rules**: phantom billing, duplicate claims, upcoding and unnecessary
>   procedures.
>
> It's Spark 4.1 writing **Iceberg v3** tables, so every change is versioned and auditable, and new claims are
> **MERGEd in**, not reloaded. That's what the workflow will do with 200 new claims in a few minutes."

▶ Do (optional): **Data Explorer / Hue** → run the check query.

🗣 Say:
> "Same tables, different engine: no copy, no export. **10,000 claims, 1,604 flagged.** This is the data our
> dashboard, our analysts and our AI agents all work from."

↪ Bridge into the core: *"So that's the foundation. Now let's look at it the way an investigator would."* Then go
to **Scene 2** (you've already told the hook in Scene 1).

### Platform callouts inside the demo: name the feature when it appears

| On screen | Say, in one line | Platform feature |
|---|---|---|
| Scene 2: the KPIs | *"Computed by Spark on CDE, straight from Iceberg."* | Data Engineering + open Iceberg |
| Scene 3: the claim detail | *"The explanation was written by Mistral, running as a service on the platform."* | Mistral AI on Anywhere Cloud |
| Scene 4: the agent's SQL | *"It reads the same tables in place through the Lakehouse Engine. Zero-copy, read-only."* | Lakehouse Engine (Iceberg + Trino) |
| Scene 5: Run workflow | *"Its worker runs in Cloudera AI, next to the data."* | Cloudera AI |
| Scene 6: Ask the data | *"Text-to-SQL on our own model endpoint in Cloudera AI."* | Cloudera AI Inference |
| Scene 8: Approve | *"Same principle as Maui: nothing changes until a person approves it."* | Maui's approval principle |
| Scene 9: KPIs move | *"Written back to Iceberg: versioned, auditable, and visible to every engine at once."* | Iceberg v3 + audit lineage |

---

## Scene 1: the hook (0:00–1:00)

**Screen:** the Console header. Don't click anything yet.

🗣 Say:
> "In June, the Department of Justice charged **455 people**, including **90 doctors**, in **over $6.5 billion** of
> alleged false health care claims: wound care, telemedicine, genetic testing, unnecessary tests. And that's only
> what was caught. Industry estimates put fraud at **3% or more of all health spending**.
>
> Most of it is found **after the money has gone out**: pay first, chase later, and recovery is slow and
> expensive.
>
> What I'll show you is the opposite: **catch it before payment**. Four of the classic schemes, phantom billing,
> duplicate claims, upcoding and medically unnecessary services, are flagged by rules in the lakehouse. A team of AI
> agents investigates them, and a human makes the final call, all in about three minutes."

↪ Bridge: *"Let's start with the data."*

## Scene 2: the lakehouse (1:00–2:30)

**Screen:** the KPI header, then **📋 Case queue**.

👉 Point at the KPIs: **1,604 flagged cases · $2,339,746 at risk · 681 high risk**.

🗣 Say:
> "This is 10,000 claims, with patients and providers, in **Iceberg tables in the Cloudera lakehouse**. Spark jobs on
> Cloudera Data Engineering clean the data and apply **four fraud rules**: phantom billing, duplicate claims,
> upcoding and unnecessary procedures.
>
> 1,604 claims are flagged, $2.3 million. And these are **rules, not guesses**: every flag can be explained to an
> auditor or a provider."

▶ Do: open **📋 Case queue**. It opens filtered to **HIGH** risk and **OPEN** status.

🗣 Say:
> "This is the investigators' work queue, sorted by risk. Each row already has a risk score and a recommended action."

↪ Bridge: *"Let's open one."*

## Scene 3: one case, no black box (2:30–4:00)

▶ Do: click **C05977**, then **🔎 Claim detail**. Expand the **evidence JSON**.

👉 Point:
- The explanation text.
- In the evidence: the service date is **100 days after the patient's date of death**, and the amount is **2.6× the
  peer price**.

🗣 Say:
> "Here's the design choice that matters for a regulated business: **Spark decided the risk score**, from the
> evidence. Deterministic and reproducible. **Mistral only wrote the explanation**, and only from this evidence.
>
> The AI doesn't decide whether something is fraud. It turns evidence into language an investigator can act on.
> **No black box.**"

↪ Bridge: *"Investigators don't just read cases, they ask questions. So let's give them an agent."*

> If you are running behind, merge scenes 3 and 4 and go straight to the workflow at 4:00.

## Scene 4: the investigator agent (part of 2:30–4:00, or right after)

▶ Do: **🤖 Investigator agent**, then select **Mistral Investigator · lakehouse connector**, then ask:

> *Which 3 providers look most suspicious compared with their specialty peers, and why?*

▶ Do: while it answers, open the **🔧 tool-call panel**.

🗣 Say:
> "This agent runs on the **Mistral platform** and **holds no copy of the data**. It writes SQL against the governed
> lakehouse through **Cloudera's MCP connector**, read-only. Here is every query it ran. If you want to check its
> answer, you can re-run the query yourself."

↪ Bridge: *"That's one question from one person. Now let's see what happens when new claims arrive."*

## Scene 5: start the workflow (≈4:00) ⏱

▶ Do: **🔁 Agent workflow**, check **New claims = 200** and **Providers = 3**, then click **▶ Run workflow**.

🗣 Say:
> "200 new claims just arrived. This button starts a **Mistral Workflow**: durable, step by step, and it survives
> restarts. Its worker runs in **Cloudera AI**, next to the data, not on my laptop."

▶ Do (optional, 20 seconds): switch to the **Studio Workflows** tab, and show the new execution and its child runs.

🗣 Say:
> "The same run, seen from the Mistral platform: every step, input and retry is recorded. While it works, let me
> show you one more thing."

## Scene 6: ask the data (5:00–6:30)

▶ Do: **💬 Ask the data**, then ask:

> *Total flagged amount per state, highest first*

👉 Point: the **generated SQL** above the result table.

🗣 Say:
> "This is for analysts who don't write SQL. A text-to-SQL model on **Cloudera AI Inference**, our own endpoint,
> turns the question into SQL, and a **read-only guard** checks it before it runs. It always shows the SQL, so the
> analyst can trust it, or correct it."

↪ Bridge: *"Let's check on our new claims."*

## Scene 7: the agent team (6:30–9:00)

▶ Do: back to **🔁 Agent workflow**. Walk through the phases from top to bottom.

👉 Point:
- **Ingest:** CDE added the 200 claims to the lakehouse.
- **Score + explain:** the same Spark scores and Mistral explanations as before.
- **Triage:** the Triage Lead's **pre-payment queue**, in dollars held back.
- **3 case cards:** one per provider, each with **compliance PASS**.
- The banner: **⏸ waiting for an SIU decision**.

🗣 Say:
> "While we talked, a **team of Mistral agents** did the work of an SIU analyst:
> - a **Triage Lead** decided which claims to hold before payment,
> - three **Provider Investigators** ran **in parallel**, one per provider, each comparing the provider with their
>   specialty peers,
> - a **Referral Writer** drafted an SIU referral memo,
> - and a **Compliance Reviewer** checked every memo against the facts and the lakehouse. If it finds a material
>   issue, the writer fixes it and the reviewer checks again. **The agents check their own work.**"

▶ Do: open one case's **Referral memo**.

🗣 Say:
> "Every number in this memo comes from the evidence, and the reviewer verified it. We gave the agents a **shared
> metrics contract**, the same way you'd align a team of human analysts on definitions."

> If one card shows **ISSUES → PASS**, point at it: *"Here the reviewer caught something, and the writer fixed it.
> That's the self-correction loop working live."*

↪ Bridge: *"And now the most important step: the workflow stopped and is waiting for me."*

## Scene 8: human in the loop (≈9:00) ⏱

▶ Do: on each case, click **✅ Approve referral**. For one of them you can instead click **📄 Request info**, to show
that there's a choice.

🗣 Say:
> "**Nothing reaches the SIU without a human decision.** The agents do the legwork; a person makes the call. And
> every decision is recorded: who, when, and why."

> If nobody approves within 30 minutes, the cases default to *needs info*. A safe default, and a good talking point.

## Scene 9: close the loop (9:30–12:00)

▶ Do: watch the phases move to *recording decisions*, then *writing executive brief*, then *completed*. Open
**📈 Executive brief**.

🗣 Say:
> "The decisions are written back to Iceberg as an **audit trail**, and leadership gets a one-page brief: how much
> was **held before payment**, versus which providers went to the **SIU**."

▶ Do: click **🔄 Refresh** in the sidebar. The KPIs have moved. Then open **🗂️ Review log**.

👉 Point: your name in the reviewer column.

🗣 Say:
> "The lakehouse is updated, the dashboard reflects it, and the audit trail shows exactly who approved what."

## Scene 10 (optional): agents in Mistral's own chat (12:00–13:00)

▶ Do: **Studio Agents** tab, then **HC Fraud - Triage Lead**, then type:

> *Build today's queue and investigate the worst provider*

🗣 Say:
> "The same agents are available to business users in Mistral's own chat, with **handoffs** from the Triage Lead to
> the investigator and the writer. Same governed data, same guardrails."

## Wrap-up (13:00–14:00)

🗣 Say:
> "So, in fifteen minutes:
> - **one governed lakehouse**, with Cloudera Data Engineering and Iceberg,
> - **Spark for the facts and the rules**, auditable and reproducible,
> - **Mistral agents for reasoning and language**, working in parallel and checking their own work,
> - a **durable workflow with a human in the loop**,
> - and every answer **traceable to SQL and evidence**.
>
> We moved fraud review **before payment**, without giving up control. And every new scheme in the next DOJ
> headline is one more rule in the same pipeline."

Then: *"What would you want to see on your own claims data?"*

---

## Q&A: likely questions

| Question | Answer |
|---|---|
| *Does the AI decide what's fraud?* | No. Spark rules and scores decide; Mistral explains and drafts; a human approves. |
| *Where does the data go?* | It stays in the Cloudera lakehouse. The agents query it read-only through the MCP connector; nothing is copied into the model. |
| *Can the LLM write to our tables?* | No. The agents' SQL is read-only. The only writes are the approval decisions, made by a person. |
| *What if the AI makes a number up?* | The Compliance Reviewer checks every memo against the evidence and the lakehouse. Material issues are sent back to the writer. |
| *Which model?* | Mistral Medium 3.5 on the Mistral platform; text-to-SQL on Cloudera AI Inference. Both can be swapped. |
| *How long does a run take?* | About 3 minutes of machine time for 200 claims and 3 parallel investigations, plus the human decision. |
| *What if a step fails mid-run?* | Mistral Workflows is durable: steps retry, and every step and input is recorded in Studio. |
| *Is it real-time?* | This demo runs on demand. The same jobs can run on a schedule, or on arrival, via CDE and Airflow. |
| *Can we add our own rules?* | Yes. A rule is a Spark expression in the gold job. Add it, re-run, and the agents use it automatically. |
| *What's the difference between Maui and the Mistral agents?* | Maui is Cloudera's multi-agent interface for running the platform: setup, provisioning, operations. The Mistral agents here do the business work on the fraud cases. Both act within your access rules and wait for approval. |
| *Where can Anywhere Cloud run?* | Public cloud, sovereign cloud, your own data center or air-gapped, and workloads can move between them. |
| *Do the AI models see our PHI outside our environment?* | Mistral AI runs as a service on the platform, in your environment. The agents query the governed Iceberg tables in place, read-only. |
| *Why Spark and not just SQL for the load?* | The same job handles files, cleansing, rules, MERGE of new claims and Python UDFs, at any volume. And every job checks its own output. |
| *Can other tools use these tables?* | Yes. They are open Apache Iceberg tables: Trino, CDV, Spark and any Iceberg engine read the same data with no copy. |
| *How does it scale?* | Spark on CDE scales with the data. Investigations run as parallel child workflows. |

## If something goes wrong: what to say while you fix it

| Situation | Say | Do |
|---|---|---|
| The workflow is slow on "ingesting" | *"It's sharing the Spark cluster with other jobs: a realistic production picture."* | Carry on with scenes 6–7. At 7:00, pick the **previous completed run** in the *Run* selector |
| A Console error banner | *"Let me reconnect to the lakehouse."* | 🔄 in the sidebar. If that doesn't help: `demo.py up`, then reload the tab |
| The connector agent errors | *"Let me use the built-in agent; same model, our own tools."* | Switch to **Built-in agent · Spark tools** |
| The approve button seems to do nothing | *"The decision is a signal to the workflow; let's refresh."* | 🔄 |
