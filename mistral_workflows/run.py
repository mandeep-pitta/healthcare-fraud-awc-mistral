"""Run the worker and/or start a workflow execution on the goes02 Mistral platform.

  python mistral_workflows/run.py worker              # serve the workflow (keep running)
  python mistral_workflows/run.py start [new_claims]  # start one execution and wait for the result

Settings: MISTRAL_API_URL (default goes02 platform; NEVER the public api.mistral.ai unless you set it),
MISTRAL_API_KEY or ~/.mistral/api_key, HC_WF_DEPLOYMENT (default hc-fraud-mpitta).
"""
import asyncio
import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [REPO, os.path.join(REPO, "cai"), os.path.join(REPO, "dags"), os.path.join(REPO, "cde_jobs")]

import mistral_agent  # noqa: E402

MANAGED = bool(os.environ.get("MISTRAL_SA_TOKEN_PATH"))   # Mistral managed deployment: platform injects auth + URL
SERVER = os.environ.get("SERVER_URL", mistral_agent.API) if MANAGED else mistral_agent.API
DEPLOYMENT = os.environ.get("DEPLOYMENT_NAME") if MANAGED else os.environ.get("HC_WF_DEPLOYMENT", "hc-fraud-mpitta")
WORKFLOW = "hc-fraud-prepayment-investigation"
if not MANAGED:
    os.environ.setdefault("MISTRAL_API_KEY", mistral_agent._key())
    os.environ["SERVER_URL"] = SERVER      # the SDK defaults to https://api.mistral.ai; pin the private platform


def worker():
    from mistralai import workflows
    from mistral_workflows.hc_fraud_workflow import FraudPrepaymentInvestigation, ProviderCase
    config = None if MANAGED else workflows.WorkflowsConfig(
        worker=workflows.WorkerConfig(deployment_name=DEPLOYMENT, server_url=SERVER))
    print(f"[worker] serving {WORKFLOW} on {SERVER} (deployment {DEPLOYMENT}, {'managed' if MANAGED else 'local'})",
          flush=True)
    wfs = [FraudPrepaymentInvestigation, ProviderCase]
    asyncio.run(workflows.run_worker(wfs) if config is None else workflows.run_worker(wfs, config=config))


def start(new_claims=200):
    from mistralai.client import Mistral
    client = Mistral(api_key=os.environ["MISTRAL_API_KEY"], server_url=SERVER)
    print(f"[start] executing {WORKFLOW} (new_claims={new_claims}) on deployment {DEPLOYMENT}", flush=True)
    res = client.workflows.execute_workflow_and_wait(WORKFLOW, input={"new_claims": int(new_claims)},
                                                     deployment_name=DEPLOYMENT, polling_interval=10)
    print(json.dumps(res, indent=1, default=str)[:6000])


if __name__ == "__main__":
    cmd = sys.argv[1:2]
    if cmd == ["worker"]:
        worker()
    elif cmd == ["start"]:
        start(*(sys.argv[2:3] or [200]))
    else:
        sys.exit(__doc__)
