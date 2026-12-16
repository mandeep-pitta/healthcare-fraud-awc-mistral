# mp-cde: healthcare claims fraud pipeline (CDE + Cloudera Workflow Orchestrator)

| Path | What |
|---|---|
| `dags/hc_fraud_dags.py` | CWO / Airflow 3.4 DAGs: `hc_fraud_full_pipeline` (manual) and `hc_fraud_incremental` (hourly, starts paused) |
| `cde_jobs/hc_fraud_pipeline.py` | PySpark job (Spark 4.1, Iceberg v3): `--step silver \| gold \| explain \| incremental \| all` |
| `cde_jobs/cde_deploy.py` | Creates the CDE resource and jobs through the CDE jobs API; can also run the chain locally |

## CWO setup
1. Engine Settings → Git DAG Bundles: URL `https://github.com/mandeep-pitta/mp-cde.git`, branch `main`, subpath `dags`.
2. Admin → Anywhere Cloud Connections → Add Connection → Cloudera Data Engineering, connection ID `awc_cde_default`.

The CDE jobs (`load_healthcare_csv`, `hc_fraud_silver`, `hc_fraud_gold`, `hc_fraud_explain`, `hc_fraud_incremental`, `hc_fraud_full`) run on compute `goes02-cde-cde-compute`.
