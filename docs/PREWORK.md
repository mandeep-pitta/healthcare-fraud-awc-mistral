# Prework: one-time setup before the first demo

Do this once per environment. Afterwards, [RESET_AND_RUN.md](RESET_AND_RUN.md) and
[DEMO_DAY_CHECKLIST.md](DEMO_DAY_CHECKLIST.md) are all you need.

## 1. What you need access to

| Service | What | Check |
|---|---|---|
| Cloudera Data Engineering (CDE) | A Spark 4.1 compute (goes02: `goes02-cde-cde-compute`) | CDE UI → Jobs opens |
| Iceberg catalog | Default catalog: `harmony_catalog` in Spark, `harmonycatalog` in Trino. The schema `healthcare` is created by the jobs | Hue / Trino can run `SHOW SCHEMAS FROM harmonycatalog` |
| Anywhere Cloud access key | Client ID + secret, used by the scripts to call CDE | Console → access keys |
| Cloudera AI workbench | A project from this Git repo, Python 3.14 runtime | Workbench → New Project → Git |
| Mistral platform | An API key, plus the CLE connector (`goes02_aws_cle`) enabled in the workspace | Mistral console → API keys / Connectors |
| Cloudera AI Inference (optional) | A SQLCoder endpoint + token for **Ask the data** | Model endpoints page |

## 2. The data: the 10k CSV files

The synthetic data is **already in this repo**, under `data/`. You don't need to upload anything by hand:

| File | Rows | Becomes (Bronze) |
|---|---|---|
| `data/patients_10k.csv` | 2,000 | `healthcare.patients_10k` |
| `data/providers_10k.csv` | 200 | `healthcare.providers_10k` |
| `data/claims_10k.csv` | 10,000 | `healthcare.claims_10k` |

Loading works in two steps:
1. **Upload:** `cde_deploy.py deploy` uploads the CSVs, with the Spark scripts, to the CDE files resource
   `hc_fraud_pipeline` (`data/*.csv`).
2. **Load:** the CDE job `hc_fraud_load` reads them from the mounted resource and writes the Bronze Iceberg tables,
   with all columns as strings. Then `hc_fraud_full` builds Silver, Gold and the evidence.

To use your own data, replace the three files, keeping the same names and columns, and run the load again.

## 3. Load everything: choose one way

### A. From the CAI project (recommended)

1. Create the CAI project from Git (Python 3.14), and set the project environment variables listed in
   [CAI_FORK_SETUP.md](CAI_FORK_SETUP.md#2-project-environment-variables).
2. Open a session and, in its terminal, run:
   ```bash
   python cai/setup_project.py --load-data
   ```
   This takes about 25 minutes. It deploys the CDE resource and jobs, uploads the CSVs, and runs `hc_fraud_load` and
   `hc_fraud_full`. Then it runs the Mistral explanations, deploys the 6 Studio agents, creates the CAI jobs and
   starts the workflow worker.
3. Run `python demo/demo.py reset`. It clears any test decisions and leaves a clean baseline.

### B. From a laptop

With the Python 3.14 environment and the `~/.cde` credentials (see [README](../README.md#prerequisites)):
```bash
python cde_jobs/cde_deploy.py deploy               # resource + CSV upload + 7 CDE jobs
python cde_jobs/cde_deploy.py run hc_fraud_load    # CSV → Bronze
python cde_jobs/cde_deploy.py run hc_fraud_full    # Silver + Gold (rules) + evidence
python cai/mistral_agent.py deploy                 # 6 Studio agents
python demo/demo.py reset                          # Mistral explanations + clean baseline
```

### C. By hand in the CDE UI (no scripts)

1. **Resources → Create resource:** type *Files*, name `hc_fraud_pipeline`.
2. Upload `cde_jobs/hc_fraud_pipeline.py`, `cde_jobs/hc_fraud_llm.py` and the three CSVs into a `data/` folder.
3. **Jobs → Create job:**
   - Spark, application file `hc_fraud_pipeline.py`, mount the resource.
   - Arguments `--step load`.
   - Configuration `spark.sql.catalog.harmony_catalog.warehouse=harmonycatalog`.
   - Run it.
4. Do the same with the arguments `--step all`, to build Silver and Gold.
5. Continue with step 3.A or 3.B for the Mistral parts.

## 4. Check the result (Hue / Trino)

```sql
SELECT 'bronze claims' AS t, count(*) FROM harmonycatalog.healthcare.claims_10k
UNION ALL SELECT 'silver claims', count(*) FROM harmonycatalog.healthcare.silver_claims
UNION ALL SELECT 'gold cases',    count(*) FROM harmonycatalog.healthcare.gold_fraud_cases
UNION ALL SELECT 'llm analysis',  count(*) FROM harmonycatalog.healthcare.fraud_llm_analysis;
```

| Table | Expected |
|---|---|
| `claims_10k` / `silver_claims` | 10,000 |
| `patients_10k` / `providers_10k` | 2,000 / 200 |
| `gold_fraud_cases` | **1,604** (sum of `amount` = $2,339,746) |
| `fraud_llm_analysis` | 1,604 |

Or run `python demo/demo.py preflight`. It checks all of this and more, and ends with 🟢 GO.

## 5. Optional extras

- **CDV dashboard:** a dataset on `healthcare.gold_fraud_cases` (`amount` is a double, so it's a measure).
- **Airflow:** [`dags/hc_fraud_dags.py`](../dags/hc_fraud_dags.py) (needs the CWO admin role, or a local Airflow 3).
