# Demo: AI-assisted healthcare fraud investigation on Cloudera Anywhere Cloud + Mistral

**Story (one line):** a health plan pays roughly 10,000 claims. Cloudera finds about 1,600 suspicious ones with Spark
rules, Mistral explains each one, and an investigator works the cases with a Mistral agent that queries the
lakehouse directly.

```
  CDE (Spark 4.1, Iceberg v3)                     Mistral platform (goes02)                  Cloudera AI
 ─────────────────────────────                  ──────────────────────────                ─────────────
 load → silver → gold (fraud rules)              mistral-medium-latest                    CAI jobs: LLM analysis,
   │                                               ▲   ▲                                    ask-data (SQLCoder)
   └─► hc_fraud_llm --hybrid ── evidence ─────────┘   │ goes02_aws_cle MCP connector       notebook: fraud_analysis
       Spark: risk score/level/action                 │ (read-only Trino SQL)              Fraud Case Console
       Mistral: explanation → fraud_llm_analysis      │                                       (Streamlit)
                                                      └──── "Healthcare Fraud Investigator" agent
                                                            queries harmonycatalog.healthcare itself
```

## Before the demo (5 minutes)

```bash
cd healthcare-fraud-awc-mistral   # your clone
python cde_jobs/cde_deploy.py run hc_fraud_full        # optional reset to the 10k baseline (rules + explanations)
python cai/deploy_cai.py run-job                       # Mistral explanations (only new/changed claims are re-sent)
caffeinate -i streamlit run cai/app/app.py             # Fraud Case Console → http://localhost:8501
```

Check:
- the Console header shows **1,604 flagged cases / $2,339,746**
- the Mistral console lists the agent **Healthcare Fraud Investigator**
- the CDE session `hc-fraud-cai` is RUNNING; the bootstrap recreates it on first use

## Talk track (about 12 minutes)

| # | Show | Say |
|---|---|---|
| 1 | CDE → Jobs (`hc_fraud_*`) and the Spark UI | "Raw claims land in Iceberg v3. Spark applies four auditable fraud rules (post-mortem billing, duplicates, upcoding, unnecessary procedures) and flags 1,604 of 10,000 claims, $2.3M at risk." |
| 2 | Console → **Overview** | KPIs, fraud by type, risk level, month and specialty. "Every number comes live from the lakehouse." |
| 3 | Console → **Case queue** → open a HIGH case (e.g. **C05977**) | "Spark decided the risk score and action. Mistral wrote the explanation from the evidence: 100 days after the date of death, 2.6× the peer price, and a provider with 15 flagged claims. The evidence JSON the model saw is right here: no black box." |
| 4 | Same claim → record **REFERRED_SIU** | "Decisions are written back to Iceberg as an append-only audit trail; the KPIs update." |
| 5 | **Investigator agent → Mistral Investigator** (lakehouse connector): *"Which 3 providers look most suspicious compared with their specialty peers, and why?"* | "This agent runs on the Mistral platform. It has no copy of the data: it writes Trino SQL and runs it through the Cloudera MCP connector, read-only. Open the tool-call panel to see every query." |
| 6 | Follow-up: *"Investigate the worst one: show its highest-risk open cases and recommend what we should do."* | Same conversation, so the agent keeps the context. |
| 7 | **Built-in agent** (Mistral tool calling, Spark tools): *"Compare PR089 and PR104, then draft an SIU referral for the highest-risk open claim of the worse one."* | "Here Mistral orchestrates our own tools: provider profiles, case search, the referral memo. Four tool calls, one memo ready for the SIU." |
| 8 | **Ask the data**: *"Total flagged amount per state, highest first"* | "A dedicated text-to-SQL model on Cloudera AI Inference (SQLCoder) for analysts, behind a read-only guard; it always shows the SQL." |
| 9 | Mistral console → the agent | "The same investigator is available to business users in Mistral's own chat UI, governed by the same connector." |
| 10 | Wrap-up | "One governed lakehouse: Spark for facts and rules, LLMs for language and reasoning, every answer traceable to SQL and evidence." |

## Proof points (measured on this environment)

| What | Result |
|---|---|
| Fraud rules (gold) | 1,604 flagged claims, $2,339,746; rule and label agreement per type |
| Mistral explanations, hybrid | 1,604/1,604 ok, 0 retries, about 600k tokens, about 20 min on a one-core session (faster with more executors) |
| Risk spread (Spark-owned) | HIGH 681 · MEDIUM 850 · LOW 73 |
| Mistral agent via CLE connector | multi-step peer analysis in about 30 s with 4–6 read-only queries |
| Built-in agent (Mistral function calling) | 4-tool investigation plus SIU memo |
| Text-to-SQL (SQLCoder, CAI Inference) | 5/5 on the default question set, about 4 s per question |

## Design choices worth saying out loud

- **Spark scores and the LLM explains.** On their own, Mistral and SQLCoder rated nearly every case "HIGH 0.8–0.95".
  Scores therefore come from deterministic Spark logic, and the model writes only the narrative, grounded in a
  stored evidence JSON.
- **Read-only by construction.** The Mistral agent may use only the connector's read tools (`execute_read_sql`,
  `describe_table`, …). Text-to-SQL runs behind a SELECT-only guard. Writes, meaning investigator decisions, go only
  through the Console or the built-in agent's explicit `record_decision` tool.
- **Re-processing only what changed.** Each explanation is keyed by a hash of the prompt, the prompt version and the
  model, so a rerun sends only new or changed claims to the LLM.

## Known gaps

- **No CAI Applications on this workbench (501).** The Console runs locally, or on any host with Python 3.14 and
  the `~/.cde` / `~/.mistral` configuration.
- **No embeddings model** on the Mistral platform, so there is no "similar cases" search yet.
- **Agents can mis-reason numbers.** In one test the agent misread which provider deviates more from its peers.
  Keep the "check the SQL and the evidence" message in the demo.
- **Secrets.** The CDE, inference and Mistral keys are stored as CAI project environment variables. Rotate them after
  the demo.
