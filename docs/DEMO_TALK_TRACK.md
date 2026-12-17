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
 1 Hook (1 min)               the problem: pay-and-chase loses money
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

## Scene 1: the hook (0:00–1:00)

**Screen:** the Console header. Don't click anything yet.

🗣 Say:
> "Health plans lose billions a year to fraud, waste and abuse, and most of it is caught **after the money has gone
> out**: pay first, chase later. Recovering that money is slow and expensive.
>
> What I'll show you is the opposite: **catch it before payment**. New claims land in the lakehouse, rules flag
> them, a team of AI agents investigates them, and a human makes the final call, all in about three minutes."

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
> We moved fraud review **before payment**, without giving up control."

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
| *How does it scale?* | Spark on CDE scales with the data. Investigations run as parallel child workflows. |

## If something goes wrong: what to say while you fix it

| Situation | Say | Do |
|---|---|---|
| The workflow is slow on "ingesting" | *"It's sharing the Spark cluster with other jobs: a realistic production picture."* | Carry on with scenes 6–7. At 7:00, pick the **previous completed run** in the *Run* selector |
| A Console error banner | *"Let me reconnect to the lakehouse."* | 🔄 in the sidebar. If that doesn't help: `demo.py up`, then reload the tab |
| The connector agent errors | *"Let me use the built-in agent; same model, our own tools."* | Switch to **Built-in agent · Spark tools** |
| The approve button seems to do nothing | *"The decision is a signal to the workflow; let's refresh."* | 🔄 |
