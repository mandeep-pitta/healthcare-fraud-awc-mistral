"""
Healthcare claims fraud pipeline: Airflow 3 DAGs that orchestrate CDE jobs.

hc_fraud_full_pipeline  manual  hc_fraud_load -> hc_fraud_silver -> hc_fraud_gold -> hc_fraud_explain -> hc_fraud_llm
hc_fraud_incremental    hourly  hc_fraud_incremental -> hc_fraud_llm   (starts paused)

Runs in two places with no code change:
  * Cloudera Workflow Orchestrator: uses Cloudera's CdeTriggerRunOperator and the Airflow connection CDE_CONN
    (Admin > Anywhere Cloud Connections > Cloudera Data Engineering).
  * Any other Airflow 3 (e.g. on a laptop): falls back to hc_fraud_local.LocalCdeTriggerRunOperator, which calls the
    CDE jobs API with ~/.cde/config.yaml + ~/.cde/credentials (or CDE_* environment variables).
"""
import os
from datetime import datetime, timedelta

from airflow.sdk import DAG

try:
    from cloudera.awc.airflow.operators.cde import CdeTriggerRunOperator
except ImportError:  # not running inside Cloudera Workflow Orchestrator
    from hc_fraud_local.operator import LocalCdeTriggerRunOperator as CdeTriggerRunOperator

CDE_CONN = "awc_cde_default"
COMPUTE = os.environ.get("HC_CDE_COMPUTE", "goes02-cde-cde-compute")

default_args = {"owner": "mpitta", "retries": 1, "retry_delay": timedelta(minutes=2)}


def cde_job(task_id, job_name, timeout=1800):
    """Run an existing CDE job and wait for it; the task fails if the CDE run fails."""
    return CdeTriggerRunOperator(task_id=task_id, job_name=job_name, cde_conn_id=CDE_CONN,
                                 compute_id=COMPUTE, wait=True, timeout=timeout, job_poll_interval=15)


with DAG(
    dag_id="hc_fraud_full_pipeline",
    description="Healthcare fraud: load -> silver -> gold (fraud rules) -> explanations -> LLM analysis",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["healthcare", "fraud", "cde", "iceberg"],
    doc_md=__doc__,
):
    (cde_job("load_raw", "hc_fraud_load")
     >> cde_job("silver", "hc_fraud_silver")
     >> cde_job("gold_fraud_detection", "hc_fraud_gold")
     >> cde_job("fraud_explanations", "hc_fraud_explain")
     >> cde_job("llm_analysis", "hc_fraud_llm"))


with DAG(
    dag_id="hc_fraud_incremental",
    description="Healthcare fraud: hourly MERGE of new/corrected claims, recompute gold, LLM analysis of changes",
    start_date=datetime(2026, 12, 1),
    schedule="17 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=default_args,
    tags=["healthcare", "fraud", "cde", "iceberg"],
    doc_md=__doc__,
):
    cde_job("incremental_merge", "hc_fraud_incremental") >> cde_job("llm_analysis", "hc_fraud_llm")
