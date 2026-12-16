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
| `agent.py` | Investigator agent with six tools: `get_kpis`, `find_cases`, `get_claim`, `provider_profile`, `draft_siu_referral`, `record_decision` |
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

## Fraud Case Console

This workbench returns **"Applications are not supported"**, so `deploy` skips the app. Run the console wherever
Python 3.14 is available, with the same `~/.cde` files:

```bash
pip install streamlit pyspark_client.tar.gz cdeconnect-*.tar.gz
caffeinate -i streamlit run cai/app/app.py          # http://localhost:8501
```

On a workbench that supports Applications, `deploy` creates **Fraud Case Console** (`cai/app/launch.py`) automatically.

Tabs:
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
