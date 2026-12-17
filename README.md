# mp-cde: healthcare claims fraud pipeline on Cloudera Anywhere Cloud

A self-contained demo with these stages:
1. Synthetic claims data is loaded into Iceberg tables with **Cloudera Data Engineering (CDE)** Spark jobs.
2. The data is cleaned, and fraud rules flag suspicious claims.
3. A simulated (or real) LLM explains each case.
4. **Airflow** orchestrates the jobs.
5. The results are served through Trino and **Cloudera Data Visualization (CDV)**.

```
data/*.csv ─► hc_fraud_load ─► hc_fraud_silver ─► hc_fraud_gold ─► hc_fraud_explain ─► hc_fraud_llm
              raw *_10k        silver_*           gold_fraud_*     fraud_explanations   fraud_llm_analysis
                                     ▲                   (CDV: gold_fraud_cases)
          hc_fraud_incremental ──────┘ MERGE new + corrected claims (hourly)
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
| `cai/` | Cloudera AI layer: LLM analysis job, investigator agent and the Streamlit Fraud Case Console (see [cai/README.md](cai/README.md)) |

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
