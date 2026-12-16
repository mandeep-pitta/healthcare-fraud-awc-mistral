"""Drop-in stand-in for cloudera.awc.airflow.operators.cde.CdeTriggerRunOperator.

Used only when the Cloudera provider is not installed (e.g. Airflow on a laptop). Same arguments;
triggers an existing CDE job through the CDE jobs API and, with wait=True, fails the task if the run fails.
"""
from airflow.exceptions import AirflowException
from airflow.sdk import BaseOperator

from hc_fraud_local import cde_api


class LocalCdeTriggerRunOperator(BaseOperator):
    template_fields = ("job_name", "compute_id", "overrides")

    def __init__(self, *, job_name, cde_conn_id=None, compute_id=None, overrides=None, wait=True,
                 timeout=0, job_poll_interval=10, deferrable=False, durable=True, **kwargs):
        super().__init__(**kwargs)
        self.job_name, self.compute_id, self.overrides = job_name, compute_id, overrides or {}
        self.wait, self.timeout, self.job_poll_interval = wait, timeout, job_poll_interval

    def execute(self, context):
        run_id = cde_api.trigger_run(self.job_name, self.compute_id, self.overrides)
        self.log.info("Triggered CDE job %s, run id %s", self.job_name, run_id)
        if not self.wait:
            return run_id
        state = cde_api.wait_run(run_id, timeout=self.timeout or 0, poll=self.job_poll_interval,
                                 log=self.log.info)
        for line in cde_api.run_log_lines(run_id):
            self.log.info("%s", line)
        if state.lower() != "succeeded":
            raise AirflowException(f"CDE job {self.job_name} run {run_id} ended with {state}")
        return run_id
