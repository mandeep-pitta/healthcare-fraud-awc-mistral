# Cloudera AI: LLM job, investigator agent and Fraud Case Console

```
CDE pipeline (load → silver → gold) ──► healthcare.* Iceberg tables ◄── CDE Spark Connect session "hc-fraud-cai"
                                                   ▲                         ▲ (created on demand by bootstrap.py)
          ┌────────────────────────────────────────┼─────────────────────────┤
          │ CAI job  hc-fraud-llm-analysis   evidence → prompt → mock / real LLM → fraud_llm_analysis (MERGE)
          │ agent.py FraudAgent              tools over the tables; simulated or OpenAI-compatible tool calling
          │ app/app.py Fraud Case Console    KPIs · case queue · claim detail · decisions → fraud_case_reviews · agent chat
          └──────────────────────────────────────────────────────────────────────────────────────────────
```

| File | Role |
|---|---|
| `bootstrap.py` | Installs the CDE Spark Connect client from `vendor/`, writes the CDE config from env vars, finds or creates the session `hc-fraud-cai`, and returns a SparkSession |
| `jobs/run_llm_analysis.py` | CAI job entry point: runs `cde_jobs/hc_fraud_llm.py` and uploads its log to CDE resource `hc_fraud_pipeline/cai_logs/` |
| `fraud_data.py` | Data layer: KPIs, breakdowns, case queue, claim detail, provider profile, and `record_review` (append-only audit trail) |
| `mistral_agent.py` | Mistral platform agent **Healthcare Fraud Investigator**: read-only Trino SQL on `harmonycatalog.healthcare` via the `goes02_aws_cle` MCP connector (`deploy`, `ask`) |
| `ask_data.py` | Text-to-SQL: question → Cloudera AI Inference SQL model → read-only guard → Spark SQL on the session view `fraud_cases` |
| `notebooks/fraud_analysis.ipynb` | JupyterLab notebook for CAI sessions: connect, ask questions, write your own Spark SQL, use the agent |
| `jobs/run_ask_data.py` | CAI job `hc-fraud-ask-data`: answers a question set and logs the SQL and results |
| `agent.py` | Investigator agent with seven tools (`ask_data` plus the six below): `get_kpis`, `find_cases`, `get_claim`, `provider_profile`, `draft_siu_referral`, `record_decision` |
| `app/app.py`, `app/launch.py` | Streamlit console; `launch.py` is the CAI Application entry point |
| `deploy_cai.py` | Uploads code and client tarballs, sets the project env, creates the job (and the app where supported), runs the job |

## Deploy and run

```bash
python cai/deploy_cai.py deploy                   # project healthcare_fraud_detection (CAI_PROJECT to change)
python cai/deploy_cai.py run-job                  # incremental: only new/changed prompts
python cai/deploy_cai.py run-job --full-refresh   # re-analyse every flagged claim
```

`deploy` copies the CDE settings from your `~/.cde/config.yaml` and `~/.cde/credentials` into the project environment
(`CDE_DE_ENDPOINT`, `CDE_AWC_ENDPOINT`, `CDE_AWC_CLIENT_ID`, `CDE_AWC_CLIENT_SECRET`). It reads the CAI API key from
`~/.cai/credentials`. The Spark Connect client tarballs are taken from `HC_VENDOR_SRC`; download them from
CDE → Sessions → Connect.

## Ask the data (text-to-SQL with Cloudera AI Inference)

Set these in the project environment; `deploy` does it, reading the token from `~/.cai/inference_token`:
`SQL_LLM_URL` (…/endpoints/llama-3-sqlcoder-8b/openai/v1), `SQL_LLM_MODEL` (`defog/llama-3-sqlcoder-8b`) and
`SQL_LLM_API_KEY`.

```bash
python cai/deploy_cai.py run-ask                                   # default question set as a CAI job
python cai/deploy_cai.py run-ask "Total flagged amount per state"  # your own questions
python cai/ask_data.py "How many open HIGH risk cases per specialty?"   # locally
```

In a CAI **JupyterLab (Python 3.14)** session, open `cai/notebooks/fraud_analysis.ipynb`.

How it stays accurate and safe:
- **One wide view.** The model sees one pre-joined, commented view (`fraud_cases`) plus `gold_fraud_detection` for
  rates. Against six normalised tables it guessed columns from the wrong table about half the time.
- **No misleading columns.** The column notes state that every row is already flagged, and the view leaves out the
  payer `status` column. Otherwise the model filtered on `'Flagged for Review'` and under-counted, for example 240
  duplicates instead of 364.
- **Read-only guard.** Only `SELECT`/`WITH` queries run, no DDL/DML keywords are allowed, and only `fraud_cases` and
  `healthcare.*` may be referenced. Results are capped at 200 rows.
- **One repair attempt.** A Spark error is sent back to the model together with the valid column list.
- **Measured:** 5/5 on the default question set in CAI, about 4 s and about 650 tokens per question. Check the SQL
  for anything you plan to act on.

## Fraud Case Console

This workbench returns **"Applications are not supported"**, so `deploy` skips the app. Run the console wherever
Python 3.14 is available, with the same `~/.cde` files:

```bash
pip install streamlit pyspark_client.tar.gz cdeconnect-*.tar.gz
caffeinate -i streamlit run cai/app/app.py          # http://localhost:8501
```

On a workbench that supports Applications, `deploy` creates **Fraud Case Console** (`cai/app/launch.py`) automatically.

Tabs:
- **Ask the data:** a plain-English question → the generated SQL, a table and an automatic bar chart.
- **Overview:** cases by type, risk, month, review status and specialty; top providers.
- **Case queue:** filter by risk, type, status or search. Selecting a row opens it.
- **Claim detail:** LLM explanation, evidence JSON, decision form and review history.
- **Investigator agent:** chat, showing the tool calls the agent made.
- **Review log:** the latest decisions.

Decisions are appended to `healthcare.fraud_case_reviews`, so every change is kept. KPIs use each claim's latest
decision.

## Agent

```bash
python cai/agent.py "summary" "top open high risk phantom cases" "explain C05977" "profile PR090" \
                    "draft an SIU referral for C05977" "mark C05977 as confirmed fraud"
```

- **Simulated brain (default):** a deterministic intent planner plus templated answers. It needs no model.
- **Endpoint brain:** set `LLM_ENDPOINT_URL` (an OpenAI-compatible `/v1/chat/completions` URL), `LLM_MODEL` and
  `LLM_API_KEY`. The same six tools are then offered to the model with function calling, for up to 6 rounds.
  This path has not been tested against a live model yet.

## Platform notes (learned the hard way)

| Behaviour on this CAI workbench | Handling |
|---|---|
| Job scripts run in a kernel with **no `__file__`**, and the cwd is `/home/cdsw` | Entry scripts fall back to `os.getcwd()` |
| `SystemExit(0)` inside the kernel is reported as a **failed** run | Raise only on real errors |
| Files written by jobs are **not visible** in the project, and job logs are **not readable** through the API | The job uploads its log to the CDE resource; `run-job` prints it |
| The `UploadFile` API **does not overwrite** an existing file | `deploy` deletes, uploads, then verifies by downloading |
| Python UDFs over Spark Connect need **the same Python minor version** as CDE (3.14) | The deploy uses the Python 3.14 PBJ Workbench runtime |
| CDE Spark Connect sessions expire (TTL) | `bootstrap.ensure_session()` recreates `hc-fraud-cai` (TTL `HC_SESSION_TTL`, default 4h) |

## Mistral

- `python cai/mistral_agent.py deploy` creates or updates the agent; `python cai/mistral_agent.py ask "q1" "follow-up"`
  runs one conversation.
- LLM job (CAI `hc-fraud-llm-analysis`, default `HC_LLM_ARGS`): `--mode endpoint --hybrid`. Spark keeps
  risk_score, risk_level and recommended_action, and Mistral writes the explanation (JSON mode).
- Built-in agent: when no `LLM_ENDPOINT_URL` is set and a Mistral key exists, it uses Mistral function calling over
  its seven tools. Set `HC_AGENT_BRAIN=simulated` to force the deterministic planner.
- Key: `~/.mistral/api_key` locally; `MISTRAL_API_KEY` / `LLM_API_KEY` in the project environment.
- The Spark Connect session needs more than one executor core for LLM UDF work. `bootstrap.py` now creates
  sessions with dynamic allocation (up to 4 × 2 cores).

See [../docs/MISTRAL_DEMO.md](../docs/MISTRAL_DEMO.md) for the demo script.
