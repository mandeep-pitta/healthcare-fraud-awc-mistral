# Healthcare Claims Fraud on Cloudera Anywhere Cloud + Mistral AI

A self-contained, end-to-end demo with these layers:
1. **Cloudera Data Engineering (CDE):** Spark 4.1 jobs load synthetic claims into Iceberg v3, clean them, and flag
   fraud with auditable rules.
2. **LLM analysis:** Spark keeps the risk score. Mistral (or a simulated model) writes a grounded explanation per
   case.
3. **Cloudera AI (CAI):** a CAI job runs the LLM step; text-to-SQL uses SQLCoder on CAI Inference; a notebook for
   analysts.
4. **Mistral Studio:** six specialised agents work on the lakehouse through the **CLE MCP connector**, and
   **Mistral Workflows** orchestrate them: parallel investigations, a self-correcting review loop and a human
   approval gate.
5. **Fraud Case Console** (Streamlit): KPIs, case queue, decisions, agent chat and the live workflow view.
6. **Airflow** DAGs and **Trino / CDV** dashboards.

## The demo at a glance

**Demo docs:**
- [Prework](docs/PREWORK.md): one-time setup, including loading the 10k CSV files.
- [Demo day checklist](docs/DEMO_DAY_CHECKLIST.md): start-up, fixes and shutdown.
- [Reset and run](docs/RESET_AND_RUN.md): rebuild the data step by step.

### 1. The platform: who does what

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontFamily":"Inter, Segoe UI, Helvetica, sans-serif","lineColor":"#94A3B8","primaryTextColor":"#1E293B","edgeLabelBackground":"#FFFFFF"}}}%%
flowchart LR
  CSV["📄 Synthetic data<br/>10,000 claims · 2,000 patients · 200 providers"]
  U(["👤 SIU investigator"])

  subgraph AWC["Cloudera Anywhere Cloud"]
    direction TB
    CDE["⚙️ Cloudera Data Engineering<br/>Spark 4.1 jobs"]
    subgraph LH["🧊 Iceberg lakehouse · schema healthcare"]
      direction LR
      BR[("Bronze<br/>raw *_10k")]
      SI[("Silver<br/>silver_*")]
      GO[("Gold<br/>gold_fraud_cases")]
      AI[("AI + audit<br/>fraud_llm_analysis<br/>fraud_case_reviews")]
      BR --> SI --> GO --> AI
    end
    CAI["🧠 Cloudera AI job<br/>Mistral Workflows worker"]
    INF["🔤 Cloudera AI Inference<br/>SQLCoder text-to-SQL"]
    CDV["📊 CDV dashboard"]
    MAUI["🧭 Cloudera Maui<br/>multi-agent interface<br/>runs the platform"]
  end

  subgraph MIS["Mistral AI platform"]
    direction TB
    WF["🔁 Mistral Workflows<br/>prepayment investigation"]
    AG["🤖 6 Studio agents<br/>Mistral Medium 3.5"]
    CON["🔌 CLE MCP connector<br/>read-only SQL"]
  end

  UI["🖥️ Fraud Case Console<br/>Streamlit"]

  CSV --> CDE
  CDE -- "load · clean · rules" --> LH
  GO --> CDV
  U --> UI
  UI -- "KPIs · cases · decisions" --> LH
  UI -- "Ask the data" --> INF
  UI -- "start · watch · approve" --> WF
  WF -- "runs each step on" --> CAI
  CAI -- "Spark Connect" --> LH
  CAI -- "asks" --> AG
  AG --> CON
  CON -- "Trino" --> LH
  MAUI -. "set up · operate<br/>(with approval)" .-> CDE

  classDef neutral fill:#F8FAFC,stroke:#94A3B8,stroke-width:1px,color:#1E293B
  classDef bronze fill:#F1DCC7,stroke:#A86B3C,stroke-width:1.5px,color:#4A2C14
  classDef silver fill:#E5E7EB,stroke:#9CA3AF,stroke-width:1.5px,color:#1F2937
  classDef gold fill:#FBEBB5,stroke:#C9A227,stroke-width:1.5px,color:#4D3B00
  classDef ai fill:#E0F2FE,stroke:#7DB7DA,stroke-width:1px,color:#0C3A5B
  classDef cloudera fill:#FFF4EC,stroke:#E8A87C,stroke-width:1px,color:#5A2E0E
  classDef mistral fill:#FCF1F6,stroke:#E3A3C1,stroke-width:1px,color:#5B1F3B
  classDef human fill:#FEF9E7,stroke:#D9B44A,stroke-width:1.5px,color:#4D3B00
  class CSV,UI,CDV neutral
  class BR bronze
  class SI silver
  class GO gold
  class AI ai
  class CDE,CAI,INF,MAUI cloudera
  class WF,AG,CON mistral
  class U human
  style AWC fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1px,color:#334155
  style MIS fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1px,color:#334155
  style LH fill:#F8FAFC,stroke:#CBD5E1,stroke-width:1px,color:#334155
```

### 2. The medallion pipeline (CDE Spark jobs)

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontFamily":"Inter, Segoe UI, Helvetica, sans-serif","lineColor":"#94A3B8","primaryTextColor":"#1E293B","edgeLabelBackground":"#FFFFFF"}}}%%
flowchart LR
  CSV["📄 data/*.csv"]
  B[("Bronze<br/>patients_10k · providers_10k · claims_10k<br/>raw, all strings")]
  S[("Silver<br/>silver_patients · silver_providers · silver_claims<br/>typed, cleaned, + silver_claims_rejects")]
  G[("Gold<br/>gold_fraud_detection · gold_fraud_cases<br/>4 fraud rules · 1,604 cases · $2.34M")]
  E[("fraud_explanations<br/>rule evidence")]
  L[("fraud_llm_analysis<br/>Spark risk score + Mistral text")]
  INC["hc_fraud_incremental<br/>MERGE new + corrected claims"]

  CSV -- "hc_fraud_load" --> B
  B -- "hc_fraud_silver" --> S
  S -- "hc_fraud_gold" --> G
  G -- "hc_fraud_explain" --> E
  E -- "hc_fraud_llm --hybrid" --> L
  INC -. "workflow step 1 / hourly" .-> S

  classDef neutral fill:#F8FAFC,stroke:#94A3B8,stroke-width:1px,color:#1E293B
  classDef bronze fill:#F1DCC7,stroke:#A86B3C,stroke-width:1.5px,color:#4A2C14
  classDef silver fill:#E5E7EB,stroke:#9CA3AF,stroke-width:1.5px,color:#1F2937
  classDef gold fill:#FBEBB5,stroke:#C9A227,stroke-width:1.5px,color:#4D3B00
  classDef ai fill:#E0F2FE,stroke:#7DB7DA,stroke-width:1px,color:#0C3A5B
  class CSV,INC neutral
  class B bronze
  class S silver
  class G gold
  class E,L ai
```

### 3. What happens when you click ▶ Run workflow

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontFamily":"Inter, Segoe UI, Helvetica, sans-serif","lineColor":"#94A3B8","primaryTextColor":"#1E293B","edgeLabelBackground":"#FFFFFF"}}}%%
flowchart TB
  A(["▶ Run workflow<br/>200 new claims · 3 providers"])
  B["1 · Ingest<br/>Spark MERGE into Silver, re-run the 4 rules into Gold"]
  C["2 · Score + explain<br/>Spark sets the risk score · Mistral writes the explanation"]
  D["3 · Triage<br/>🤖 Triage Lead builds the pre-payment queue"]

  subgraph CASES["4 · One provider case per provider, 3 in parallel (child workflows)"]
    direction LR
    INV["🤖 Provider Investigator<br/>compare with specialty peers"]
    DR["🤖 SIU Referral Writer<br/>draft the memo"]
    CR{"🤖 Compliance Reviewer<br/>facts check"}
    RV["🤖 Writer revises"]
    INV --> DR --> CR
    CR -- "material issue<br/>(up to 2 rounds)" --> RV --> CR
  end

  H{{"5 · ⏸ Human decision in the Console<br/>✅ Approve · 📄 Request info · ❌ Reject"}}
  R[("6 · Record<br/>fraud_case_reviews · fraud_workflow_runs")]
  BRF["7 · 📈 Executive brief<br/>🤖 Executive Briefer: payment holds vs SIU referrals"]

  A --> B --> C --> D --> CASES
  CASES -- "compliance PASS" --> H
  H --> R --> BRF
  H -. "no decision in 30 min → NEEDS_INFO" .-> R

  classDef neutral fill:#F8FAFC,stroke:#94A3B8,stroke-width:1px,color:#1E293B
  classDef cloudera fill:#FFF4EC,stroke:#E8A87C,stroke-width:1px,color:#5A2E0E
  classDef mistral fill:#FCF1F6,stroke:#E3A3C1,stroke-width:1px,color:#5B1F3B
  classDef ai fill:#E0F2FE,stroke:#7DB7DA,stroke-width:1px,color:#0C3A5B
  classDef human fill:#FEF9E7,stroke:#D9B44A,stroke-width:1.5px,color:#4D3B00
  class A neutral
  class B,C cloudera
  class D,INV,DR,CR,RV,BRF mistral
  class R ai
  class H human
  style CASES fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1px,color:#334155
```

About 3 minutes of machine time, plus the human decision. The agents only read; the only write is the human
decision.

### 4. The 15-minute demo flow

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontFamily":"Inter, Segoe UI, Helvetica, sans-serif","lineColor":"#94A3B8","primaryTextColor":"#1E293B","edgeLabelBackground":"#FFFFFF"}}}%%
flowchart LR
  subgraph S1["Before the workflow · 0–4 min"]
    direction TB
    a1["0:00 Hook + KPIs<br/>1,604 cases · $2.34M"] --> a2["1:00 Case queue<br/>→ claim C05977"]
    a2 --> a3["1:30 Claim detail<br/>Spark decides, Mistral explains"]
    a3 --> a4["2:30 Investigator agent<br/>SQL via the CLE connector"]
  end
  subgraph S2["While it runs · 4–9 min"]
    direction TB
    b1["4:00 ▶ Run workflow"] --> b2["4:30 Studio:<br/>execution + child runs"]
    b2 --> b3["5:00 Ask the data<br/>text-to-SQL"]
    b3 --> b4["6:30 Agent team<br/>3 cases · compliance PASS"]
  end
  subgraph S3["Close the loop · 9–14 min"]
    direction TB
    c1["9:00 ✅ Approve each case"] --> c2["9:30 Executive brief"]
    c2 --> c3["12:00 🔄 KPIs moved<br/>Review log = audit trail"]
    c3 --> c4["14:00 Wrap-up"]
  end
  S1 --> S2 --> S3

  classDef neutral fill:#F8FAFC,stroke:#94A3B8,stroke-width:1px,color:#1E293B
  classDef key fill:#FEF9E7,stroke:#D9B44A,stroke-width:1.5px,color:#4D3B00
  class a1,a2,a3,a4,b2,b3,b4,c2,c3,c4 neutral
  class b1,c1 key
  style S1 fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1px,color:#334155
  style S2 fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1px,color:#334155
  style S3 fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1px,color:#334155
```

## Repository

| Path | What |
|---|---|
| `data/` | `patients_10k.csv` (2,000), `providers_10k.csv` (200), `claims_10k.csv` (10,000), all synthetic |
| `cde_jobs/hc_fraud_pipeline.py` | Spark job: `--step load \| silver \| gold \| explain \| incremental \| all` |
| `cde_jobs/hc_fraud_llm.py` | Spark job: LLM analysis, `--mode mock \| endpoint` (see [docs/LLM_SIMULATION.md](docs/LLM_SIMULATION.md)) |
| `cde_jobs/cde_deploy.py` | Creates the CDE resource and jobs, then runs them (`deploy`, `run`, `pipeline`, `every`) |
| `dags/hc_fraud_dags.py` | Airflow 3 DAGs `hc_fraud_full_pipeline` (manual) and `hc_fraud_incremental` (hourly, starts paused) |
| `dags/hc_fraud_local/` | CDE API client plus a stand-in operator, so the DAGs also run outside Cloudera Workflow Orchestrator |
| `docs/MISTRAL_DEMO.md` | **Demo script**: Mistral agent over the CLE connector, hybrid explanations, talk track and proof points |
| `docs/LLM_SIMULATION.md` | How to simulate an LLM in a Spark job, and how to switch to a real endpoint |
| `cai/` | Cloudera AI layer: LLM analysis job, agents, text-to-SQL, Streamlit Fraud Case Console (see [cai/README.md](cai/README.md)) |
| `cai/mistral_agent.py` | Deploys the five Mistral Studio agents (CLE connector, handoffs); `ask()` for conversations |
| `mistral_workflows/` | Mistral Workflows: `hc-fraud-prepayment-investigation` + child `hc-fraud-provider-case`, worker, client (see [docs/MISTRAL_WORKFLOWS.md](docs/MISTRAL_WORKFLOWS.md)) |
| `demo/demo.py` + `docs/DEMO_RUNBOOK.md` | **Demo control** (`preflight` / `reset` / `up` / `down` / `rehearse`) and the 15-minute runbook with fallbacks |
| `docs/MISTRAL_WORKFLOWS.md` | **Studio agents + workflows: setup, run, human approval, reset, status** |

## Fastest path: a CAI project from this repo

Fork → CAI **New Project → Git** (Python 3.14) → set 5 environment variables → in a session run
`python cai/setup_project.py`. See **[docs/CAI_FORK_SETUP.md](docs/CAI_FORK_SETUP.md)**.

## Setup from scratch (in order)

| # | Step | Command / where | Details |
|---|---|---|---|
| 1 | Python 3.14 env + clients | `uv venv --seed --python 3.14 .venv`, then `pip install <pyspark_client.tar.gz> <cdeconnect-*.tar.gz> mistralai-workflows==4.2.1 streamlit requests` | the tarballs come from CDE → Sessions → Connect |
| 2 | Credentials | `~/.cde/config.yaml`, `~/.cde/credentials`, `~/.mistral/api_key`, `~/.cai/credentials`, optionally `~/.cai/inference_token` (all mode 600) | below + [docs/MISTRAL_WORKFLOWS.md](docs/MISTRAL_WORKFLOWS.md) |
| 3 | CDE jobs + data | `python cde_jobs/cde_deploy.py deploy && python cde_jobs/cde_deploy.py pipeline` | section 1 |
| 4 | Mistral explanations | `python cde_jobs/hc_fraud_llm.py --connect cai --mode endpoint --hybrid ...` or `python cai/deploy_cai.py run-job` | section 3, [docs/MISTRAL_DEMO.md](docs/MISTRAL_DEMO.md) |
| 5 | CAI project (optional) | `python cai/deploy_cai.py deploy` | [cai/README.md](cai/README.md) |
| 6 | Mistral Studio agents | `python cai/mistral_agent.py deploy` | [docs/MISTRAL_WORKFLOWS.md](docs/MISTRAL_WORKFLOWS.md) |
| 7 | Workflow worker (Cloudera AI job) | `python cai/deploy_cai.py start-worker` | runs 12 h; laptop alternative `HC_LOCAL_WORKER=1 python demo/demo.py up` |
| 8 | Console | `streamlit run cai/app/app.py` → http://localhost:8501 | section 3 |
| 9 | Demo | `python demo/demo.py preflight` → 🟢 GO, then follow [docs/DEMO_RUNBOOK.md](docs/DEMO_RUNBOOK.md) | `demo.py reset` afterwards |

Never commit credential files. The code reads them from `~/` or from environment variables only.

## Prerequisites

- A CDE engine with a Spark 4.1 compute. Tables land in the default Iceberg catalog (`harmony_catalog` in Spark,
  `harmonycatalog` in Trino) under the database `healthcare`.
- An Anywhere Cloud access key, stored in `~/.cde/credentials`:
  ```ini
  [default]
  awc_client_id = ...
  awc_client_secret = ...
  ```
- `~/.cde/config.yaml`. The `de-endpoint` must be the **bare jobs host**, with no path:
  ```yaml
  credentials-file: /Users/<you>/.cde/credentials
  de-endpoint: https://cde-jobs-<...>.cloudera-labs.com
  awc-endpoint: https://console.<...>.cloudera-labs.com
  ```
- Python 3.10 or later with `requests`, which is all that `cde_deploy.py` needs.

Edit `COMPUTE` in `cde_jobs/cde_deploy.py` and `dags/hc_fraud_dags.py` if your compute is not `goes02-cde-cde-compute`.

## 1. Deploy the CDE jobs (one time; rerun after code changes)

```bash
python cde_jobs/cde_deploy.py deploy
```

This creates the files resource `hc_fraud_pipeline` with both scripts and `data/`, plus seven jobs:

| Job | Does | Expected result on the 10k data |
|---|---|---|
| `hc_fraud_load` | CSV → `patients_10k`, `providers_10k`, `claims_10k` (all columns as strings) | 2,000 / 200 / 10,000 |
| `hc_fraud_silver` | Typed and cleaned `silver_*`, plus `silver_claims_rejects` and `ref_dx_proc_rules` | 0 rejects, 66 deceased patients, 10 zip codes restored |
| `hc_fraud_gold` | Fraud rules → `gold_fraud_detection` (all claims) and `gold_fraud_cases` (flagged) | **1,604 cases, $2,339,746, $1,458.69 average** |
| `hc_fraud_explain` | Template explanations UDF → `fraud_explanations` (Iceberg v3) | 1,604 rows |
| `hc_fraud_llm` | Evidence → prompt → mock LLM → `fraud_llm_analysis` (MERGE) | 1,604 rows, risk levels and actions |
| `hc_fraud_incremental` | 200 new and 5 corrected claims → MERGE `silver_claims` → gold → explanations | Cases go up after every run |
| `hc_fraud_full` | silver + gold + explain; resets everything to the baseline | as above |

Every job prints `[check] OK ...` lines in its driver log, which `cde_deploy.py run` shows.

## 2. Run the pipeline

**Option A: from your laptop, with no Airflow needed**
```bash
python cde_jobs/cde_deploy.py pipeline      # load → silver → gold → explain → llm, stops at the first failure
python cde_jobs/cde_deploy.py every 60      # incremental + llm every 60 minutes (Ctrl+C to stop)
```

> Local runs (options A and C) only make progress while the laptop is awake. If the Mac sleeps, polling pauses; the
> CDE job itself keeps running. Prefix long runs with `caffeinate -i` on macOS.

**Option B: Cloudera Workflow Orchestrator (CWO).** These steps need the CWO admin or operator role.
1. Engine Settings → Git DAG Bundles: this repo, branch `main`, subpath `dags`.
2. Admin → Anywhere Cloud Connections → Add Connection → Cloudera Data Engineering, with connection ID
   `awc_cde_default`.
3. Trigger `hc_fraud_full_pipeline`. Unpause `hc_fraud_incremental` if you want it to run hourly.

**Option C: any Airflow 3 (e.g. local).** The DAGs detect that Cloudera's provider is missing and use
`dags/hc_fraud_local`, which reads `~/.cde/`.
```bash
pip install "apache-airflow==3.1.*" requests
export AIRFLOW_HOME=~/airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
airflow dags test hc_fraud_full_pipeline          # runs the whole chain once, in the foreground
# or: airflow standalone   →  http://localhost:8080
```

## 3. AI layer on Cloudera AI

```bash
python cai/deploy_cai.py deploy && python cai/deploy_cai.py run-job   # LLM analysis as a CAI job
streamlit run cai/app/app.py                                         # Fraud Case Console + agent chat
```

See [cai/README.md](cai/README.md).

## 4. Look at the results (Trino / Hue / CDV)

```sql
SELECT fraud_type, detection_source, count(*) AS cases, sum(amount) AS amount
FROM harmonycatalog.healthcare.gold_fraud_cases GROUP BY 1, 2 ORDER BY 1, 2;

SELECT risk_level, recommended_action, count(*) FROM harmonycatalog.healthcare.fraud_llm_analysis GROUP BY 1, 2;
```

For CDV, use a dataset on `healthcare.gold_fraud_cases`. `amount` is a double there, so CDV treats it as a measure.

## Fraud rules (gold)

| Fraud type | Rule |
|---|---|
| Phantom Billing | `claim_date` is after the patient's `date_of_death` |
| Duplicate Claims | Every copy after the first with the same patient, provider, date, diagnosis, procedure and amount |
| Upcoding | Diagnosis + procedure pair marked Upcoding in `ref_dx_proc_rules` (e.g. 99215 for E78.2) |
| Unnecessary Procedures | Pair marked Unnecessary in `ref_dx_proc_rules` (e.g. 73721 knee MRI for R51 headache) |

`fraud_type` is the rule result when a rule fires, otherwise the source label. `detection_source` is `RULE`, `LABEL`
or `RULE+LABEL`.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `404 page not found` on sessions or jobs | `de-endpoint` contains a path; use the bare host |
| `PYTHON_VERSION_MISMATCH` over Spark Connect | Your local Python minor version must equal the cluster's (3.14 here) |
| `No plan for TableReference` on MERGE | A Spark 4.1 bug; the jobs already stage MERGE sources into `stg_*` tables |
| Python UDF output is generic | Fraud labels must be the plural names; silver normalises them |
| CDV shows no `amount` measure | Use `gold_fraud_cases`, where `amount` is a double |
