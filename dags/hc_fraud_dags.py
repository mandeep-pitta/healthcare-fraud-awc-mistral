"""
Healthcare claims fraud pipeline: Cloudera Workflow Orchestrator (Airflow 3.4) DAGs.

hc_fraud_full_pipeline   manual   load_healthcare_csv -> hc_fraud_silver -> hc_fraud_gold -> hc_fraud_explain
hc_fraud_incremental     hourly   hc_fraud_incremental (MERGE new + corrected claims, recompute gold, MERGE explanations)

Prerequisites in CWO:
  * Admin > Anywhere Cloud Connections > Add Connection > Cloudera Data Engineering,
    connection id below (CDE_CONN), target engine = the goes02 CDE engine.
  * This file in a Git DAG bundle of the CWO instance.
"""
from datetime import datetime, timedelta

from airflow.sdk import DAG
from cloudera.awc.airflow.operators.cde import CdeTriggerRunOperator

CDE_CONN = "awc_cde_default"
COMPUTE = "goes02-cde-cde-compute"

default_args = {
    "owner": "mpitta",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def cde_job(task_id, job_name, timeout=1800):
    """Run an existing CDE job and wait for it; the task fails if the CDE run fails."""
    return CdeTriggerRunOperator(
        task_id=task_id,
        job_name=job_name,
        cde_conn_id=CDE_CONN,
        compute_id=COMPUTE,
        wait=True,
        timeout=timeout,          # cancel the CDE run if it exceeds this many seconds
        job_poll_interval=15,
    )


with DAG(
    dag_id="hc_fraud_full_pipeline",
    description="Healthcare fraud: raw load -> silver -> gold (fraud rules) -> LLM explanations",
    start_date=datetime(2026, 12, 1),
    schedule=None,                # trigger manually (or from the UI/API) before a demo
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["healthcare", "fraud", "cde", "iceberg"],
    doc_md=__doc__,
) as full_pipeline:
    load = cde_job("load_raw_csv", "load_healthcare_csv")
    silver = cde_job("silver", "hc_fraud_silver")
    gold = cde_job("gold_fraud_detection", "hc_fraud_gold")
    explain = cde_job("fraud_explanations", "hc_fraud_explain")

    load >> silver >> gold >> explain


with DAG(
    dag_id="hc_fraud_incremental",
    description="Healthcare fraud: hourly MERGE of new/corrected claims, recompute gold, MERGE explanations",
    start_date=datetime(2026, 12, 1),
    schedule="17 * * * *",        # hourly at :17
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,  # starts paused: unpause in the UI when you want it running
    default_args=default_args,
    tags=["healthcare", "fraud", "cde", "iceberg"],
    doc_md=__doc__,
) as incremental:
    cde_job("incremental_merge", "hc_fraud_incremental")
