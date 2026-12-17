#!/usr/bin/env python3
"""Deploy the fraud LLM job, investigator agent and Fraud Case Console to a Cloudera AI project (CAI API v2).

  python cai/deploy_cai.py deploy        # upload code + client tarballs, set project env, create/update job + app
  python cai/deploy_cai.py run-job [--full-refresh]   # run the LLM analysis job and wait
  python cai/deploy_cai.py run-ask ["question" ...]   # run the text-to-SQL job (default question set)
  python cai/deploy_cai.py start-worker  # start the long-running Mistral Workflows worker job (12 h)
  python cai/deploy_cai.py stop-worker   # stop the worker job (restart with start-worker after a deploy)
  python cai/deploy_cai.py worker-log    # latest worker log (shipped to the CDE resource every minute)
  python cai/deploy_cai.py app-status    # print the Fraud Case Console URL and status

Settings (env vars override defaults):
  CAI_URL          https://goes02-workbench-caiw.goes02-caiw.demos.cloudera-labs.com
  CAI_PROJECT      healthcare_fraud_detection
  CAI_API_KEY      or ~/.cai/credentials [default] api_key / awc_client_secret
  HC_VENDOR_SRC    folder with pyspark_client*.tar.gz + cdeconnect*.tar.gz (CDE > Sessions > Connect tab)
The CDE connection settings for the project are read from ~/.cde/config.yaml + ~/.cde/credentials.
"""
import configparser
import glob
import json
import os
import sys
import time

import requests

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "dags"))
from hc_fraud_local import cde_api  # noqa: E402

CAI_URL = os.environ.get("CAI_URL", "https://goes02-workbench-caiw.goes02-caiw.demos.cloudera-labs.com").rstrip("/")
PROJECT = os.environ.get("CAI_PROJECT", "healthcare_fraud_detection")
VENDOR_SRC = os.environ.get("HC_VENDOR_SRC", os.path.expanduser("~/Documents/claude-code/AWC"))
RUNTIME_MATCH = ("Python 3.14", "PBJ Workbench", "awc/marketplace")
JOB = {"name": "hc-fraud-llm-analysis", "script": "cai/jobs/run_llm_analysis.py",
       "arguments": "",          # args come from $HC_LLM_ARGS (default "--mode mock --connect cai")
       "cpu": 1, "memory": 2, "timeout": 1800}
ASK_JOB = {"name": "hc-fraud-ask-data", "script": "cai/jobs/run_ask_data.py", "arguments": "",
           "cpu": 1, "memory": 2, "timeout": 1800}
WORKER_JOB = {"name": "hc-fraud-workflow-worker", "script": "cai/jobs/run_worker.py", "arguments": "",
              "cpu": 2, "memory": 6, "timeout": 43200, "kill_on_timeout": True,
              "environment": {"HC_WF_DEPLOYMENT": "hc-fraud-cai"}}
JOBS = [JOB, ASK_JOB, WORKER_JOB]
SQL_LLM = {"SQL_LLM_URL": os.environ.get("SQL_LLM_URL", "https://goes02-inference-caii.goes02-inference.demos.cloudera-labs.com"
                          "/namespaces/c00k-goes02-infer-859422-serving-default/endpoints/llama-3-sqlcoder-8b/openai/v1"),
           "SQL_LLM_MODEL": os.environ.get("SQL_LLM_MODEL", "defog/llama-3-sqlcoder-8b")}
SQL_LLM_KEY_FILE = os.path.expanduser(os.environ.get("SQL_LLM_API_KEY_FILE", "~/.cai/inference_token"))
MISTRAL = {"MISTRAL_API_URL": os.environ.get("MISTRAL_API_URL", "https://api.goes02-mistral-cluster.demos.cloudera-labs.com"),
           "MISTRAL_MODEL": os.environ.get("MISTRAL_MODEL", "mistral-medium-latest"),
           "MISTRAL_CONNECTOR": "goes02_aws_cle"}
MISTRAL_KEY_FILE = os.path.expanduser(os.environ.get("MISTRAL_API_KEY_FILE", "~/.mistral/api_key"))
# default arguments of the hc-fraud-llm-analysis job: Spark scores + Mistral explanations
LLM_JOB_ARGS = ("--mode endpoint --hybrid --connect cai --parallelism 8 --model " + MISTRAL["MISTRAL_MODEL"] +
                " --endpoint-url " + MISTRAL["MISTRAL_API_URL"] + "/v1/chat/completions")
APP = {"name": "Fraud Case Console", "subdomain": "hc-fraud-console", "script": "cai/app/launch.py",
       "description": "Healthcare fraud case queue, LLM explanations, investigator decisions and agent chat",
       "cpu": 1, "memory": 4}
UPLOAD = (["cai/bootstrap.py", "cai/fraud_data.py", "cai/agent.py", "cai/ask_data.py", "cai/mistral_agent.py",
           "cai/requirements.txt",
           "cai/jobs/run_ask_data.py", "cai/notebooks/fraud_analysis.ipynb", "cai/jobs/run_worker.py",
           "cde_jobs/hc_fraud_pipeline.py", "mistral_workflows/__init__.py", "mistral_workflows/run.py",
           "mistral_workflows/hc_fraud_workflow.py", "mistral_workflows/steps.py", "mistral_workflows/client.py",
           "cai/app/app.py", "cai/app/launch.py", "cai/jobs/run_llm_analysis.py", "cde_jobs/hc_fraud_llm.py",
           "dags/hc_fraud_local/__init__.py", "dags/hc_fraud_local/cde_api.py"])


def api_key():
    if os.environ.get("CAI_API_KEY"):
        return os.environ["CAI_API_KEY"]
    c = configparser.ConfigParser()
    c.read(os.path.expanduser("~/.cai/credentials"))
    sec = c["default"]
    return (sec.get("api_key") or sec.get("awc_client_secret")).strip()


H = {"Authorization": f"Bearer {api_key()}"}


def cai(method, path, ok=(200, 201, 204), **kw):
    r = requests.request(method, f"{CAI_URL}/api/v2{path}", headers={**H, **kw.pop("headers", {})}, timeout=120, **kw)
    if r.status_code not in ok:
        raise SystemExit(f"{method} {path} -> {r.status_code}: {r.text[:400]}")
    return r.json() if r.content else {}


def project_id():
    for p in cai("GET", "/projects", params={"page_size": 100, "search_filter": json.dumps({"name": PROJECT})})["projects"]:
        if p["name"] == PROJECT:
            return p["id"]
    raise SystemExit(f"project {PROJECT} not found")


def runtime():
    for r in cai("GET", "/runtimes", params={"page_size": 100})["runtimes"]:
        if r["kernel"] == RUNTIME_MATCH[0] and r["editor"] == RUNTIME_MATCH[1] and RUNTIME_MATCH[2] in r["image_identifier"]:
            return r["image_identifier"]
    raise SystemExit(f"no runtime matching {RUNTIME_MATCH}")


def deploy():
    pid, rt = project_id(), runtime()
    print(f"[cai] project {PROJECT} ({pid}), runtime {rt.split('/')[-1]}")

    files = [(p, os.path.join(REPO, p)) for p in UPLOAD]
    vendor = sorted(glob.glob(os.path.join(VENDOR_SRC, "pyspark_client*.tar.gz")) +
                    glob.glob(os.path.join(VENDOR_SRC, "cdeconnect*.tar.gz")))
    if len(vendor) < 2:
        raise SystemExit(f"client tarballs not found in {VENDOR_SRC}")
    files += [(f"vendor/{os.path.basename(v)}", v) for v in vendor]
    for dest, src in files:
        # UploadFile does not replace an existing file: delete it first (404 = not there yet)
        cai("DELETE", f"/projects/{pid}/files/{requests.utils.quote(dest, safe='')}", ok=(200, 204, 404))
        with open(src, "rb") as f:
            data = f.read()
        cai("POST", f"/projects/{pid}/files", files={dest: (os.path.basename(dest), data)})
        got = requests.post(f"{CAI_URL}/api/v2/projects/{pid}/files/{requests.utils.quote(dest, safe='')}:download",
                            headers=H, timeout=120).content
        if got != data:
            raise SystemExit(f"[cai] upload of {dest} did not take effect (remote file differs)")
        print(f"[cai] uploaded {dest} (verified)")

    s = cde_api.settings()
    proj = cai("GET", f"/projects/{pid}")
    env = json.loads(proj.get("environment") or "{}")
    env.update({"CDE_DE_ENDPOINT": s["de_endpoint"], "CDE_AWC_ENDPOINT": s["awc_endpoint"],
                "CDE_AWC_CLIENT_ID": s["client_id"], "CDE_AWC_CLIENT_SECRET": s["client_secret"],
                "HC_SPARK_SESSION": "hc-fraud-cai", "HC_CDE_COMPUTE": "goes02-cde-cde-compute"})
    env.pop("HC_VENDOR_DIR", None)          # vendor/ is found next to the code
    env.update(SQL_LLM)
    if os.path.exists(SQL_LLM_KEY_FILE):
        env["SQL_LLM_API_KEY"] = open(SQL_LLM_KEY_FILE).read().strip()
    env.update(MISTRAL)
    if os.path.exists(MISTRAL_KEY_FILE):
        env["MISTRAL_API_KEY"] = env["LLM_API_KEY"] = open(MISTRAL_KEY_FILE).read().strip()
        env["HC_LLM_ARGS"] = LLM_JOB_ARGS
    cai("PATCH", f"/projects/{pid}", json={"environment": json.dumps(env)})
    print(f"[cai] project environment set: {sorted(k for k in env if k.startswith(('CDE_', 'HC_', 'SQL_', 'MISTRAL_', 'LLM_')))}")

    existing = {j["name"]: j for j in cai("GET", f"/projects/{pid}/jobs", params={"page_size": 100})["jobs"]}
    for spec in JOBS:
        body = {**spec, "runtime_identifier": rt}
        if spec["name"] in existing:
            upd = {**body, **({"environment": json.dumps(body["environment"])} if "environment" in body else {})}
            cai("PATCH", f"/projects/{pid}/jobs/{existing[spec['name']]['id']}", json=upd)   # PATCH wants a string
            print(f"[cai] updated job {spec['name']}")
        else:
            job = cai("POST", f"/projects/{pid}/jobs", json=body)
            print(f"[cai] created job {spec['name']} ({job['id']})")

    r = requests.get(f"{CAI_URL}/api/v2/projects/{pid}/applications", headers=H, timeout=60)
    if r.status_code == 501:
        print("[cai] this workbench does not support Applications; skipping the Fraud Case Console app "
              "(run it locally: streamlit run cai/app/app.py)")
        return
    app = next((a for a in r.json().get("applications", []) if a["name"] == APP["name"]), None)
    body = {**APP, "runtime_identifier": rt}
    if app:
        cai("PATCH", f"/projects/{pid}/applications/{app['id']}", json=body)
        cai("POST", f"/projects/{pid}/applications/{app['id']}:restart", json={})
        print(f"[cai] updated + restarted app {APP['name']}")
    else:
        app = cai("POST", f"/projects/{pid}/applications", json=body)
        print(f"[cai] created app {APP['name']} ({app['id']})")


def fetch_log(name="hc-fraud-llm-analysis"):
    """CAI job logs are not readable via the API here; the job uploads its log to the CDE resource instead."""
    res = cde_api.find("resources", "hc_fraud_pipeline")
    r = requests.get(f"{cde_api.settings()['de_endpoint']}/api/v1/resources/{res['id']}/cai_logs/{name}.log",
                     headers={"Authorization": f"Bearer {cde_api.token()}"}, timeout=60)
    return r.text if r.ok else f"(log not available: {r.status_code})"


def run_job(timeout=1800, env=None, name=JOB["name"]):
    pid = project_id()
    job = next(j for j in cai("GET", f"/projects/{pid}/jobs", params={"page_size": 100})["jobs"] if j["name"] == name)
    run = cai("POST", f"/projects/{pid}/jobs/{job['id']}/runs", json={"environment": env} if env else {})
    print(f"[cai] job run {run['id']} started")
    t0, last = time.time(), None
    while time.time() - t0 < timeout:
        st = cai("GET", f"/projects/{pid}/jobs/{job['id']}/runs/{run['id']}")["status"]
        if st != last:
            print(f"[cai] {int(time.time() - t0)}s status={st}")
            last = st
        if st in ("ENGINE_SUCCEEDED", "ENGINE_FAILED", "ENGINE_STOPPED", "ENGINE_TIMEDOUT"):
            break
        time.sleep(10)
    lines = [l for l in fetch_log(name).splitlines() if l.startswith(("[", "=====", "Traceback", "  File", "(log")) or "Error" in l]
    print("----- job log (key lines) -----\n" + "\n".join(lines[-60:]))
    return last


def app_status(wait=900):
    pid = project_id()
    t0 = time.time()
    while True:
        a = next(x for x in cai("GET", f"/projects/{pid}/applications", params={"page_size": 100})["applications"]
                 if x["name"] == APP["name"])
        st = a.get("status")
        if st in ("APPLICATION_RUNNING", "APPLICATION_FAILED", "APPLICATION_STOPPED") or time.time() - t0 > wait:
            break
        print(f"[cai] app status {st}")
        time.sleep(15)
    host = CAI_URL.split("//", 1)[1]
    print(f"[cai] {APP['name']}: {st}  https://{a.get('subdomain')}.{host}")
    return st


if __name__ == "__main__":
    cmd = sys.argv[1:2]
    if cmd == ["deploy"]:
        deploy()
    elif cmd == ["run-job"]:
        extra = sys.argv[2:]   # e.g. run-job --full-refresh
        base = LLM_JOB_ARGS if os.path.exists(MISTRAL_KEY_FILE) else "--mode mock --connect cai"
        env = {"HC_LLM_ARGS": base + " " + " ".join(extra)} if extra else None
        sys.exit(0 if run_job(env=env) == "ENGINE_SUCCEEDED" else 1)
    elif cmd == ["run-ask"]:
        qs = "||".join(sys.argv[2:])   # optional questions
        sys.exit(0 if run_job(env={"HC_QUESTIONS": qs} if qs else None, name=ASK_JOB["name"]) == "ENGINE_SUCCEEDED" else 1)
    elif cmd == ["start-worker"]:   # long-running: do not wait for completion
        pid = project_id()
        job = next(j for j in cai("GET", f"/projects/{pid}/jobs", params={"page_size": 100})["jobs"]
                   if j["name"] == WORKER_JOB["name"])
        run = cai("POST", f"/projects/{pid}/jobs/{job['id']}/runs", json={})
        print(f"[cai] worker job run {run['id']} started (log: CDE resource hc_fraud_pipeline/cai_logs/hc-fraud-worker.log)")
    elif cmd == ["stop-worker"]:
        pid = project_id()
        job = next(j for j in cai("GET", f"/projects/{pid}/jobs", params={"page_size": 100})["jobs"]
                   if j["name"] == WORKER_JOB["name"])
        for r in cai("GET", f"/projects/{pid}/jobs/{job['id']}/runs", params={"page_size": 20})["job_runs"]:
            if r["status"] in ("ENGINE_SCHEDULING", "ENGINE_STARTING", "ENGINE_RUNNING"):
                cai("POST", f"/projects/{pid}/jobs/{job['id']}/runs/{r['id']}:stop", json={})
                print(f"[cai] stopped worker job run {r['id']}")
    elif cmd == ["worker-log"]:
        print(fetch_log("hc-fraud-worker")[-6000:])
    elif cmd == ["app-status"]:
        sys.exit(0 if app_status() == "APPLICATION_RUNNING" else 1)
    else:
        sys.exit(__doc__)
