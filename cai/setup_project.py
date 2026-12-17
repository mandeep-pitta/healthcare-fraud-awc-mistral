#!/usr/bin/env python3
"""One-time setup of a Cloudera AI project created from this Git repository (fork) - run it INSIDE the project.

    python cai/setup_project.py            # in a CAI session (Python 3.14 runtime), or as a CAI job
    python cai/setup_project.py --load-data   # also (re)load the 10k demo data into CDE / Iceberg

Prerequisite: the project environment variables (Project Settings -> Advanced -> Environment Variables):
  required  CDE_DE_ENDPOINT, CDE_AWC_ENDPOINT, CDE_AWC_CLIENT_ID, CDE_AWC_CLIENT_SECRET, MISTRAL_API_KEY
  optional  SQL_LLM_URL, SQL_LLM_MODEL, SQL_LLM_API_KEY (text-to-SQL), MISTRAL_API_URL, MISTRAL_MODEL,
            HC_CDE_COMPUTE, HC_WF_DEPLOYMENT (default hc-fraud-cai), CAI_API_KEY (if CDSW_APIV2_KEY is not injected)

Steps (idempotent, safe to re-run):
  1. CDE: files resource + 8 Spark jobs (incl. hc_fraud_reset) (cde_jobs/cde_deploy.py deploy)
  2. data: load + rules on the 10k claims if missing (or --load-data); a live Spark session is cancelled first,
     because on the shared compute it blocks CDE batch jobs
  3. Mistral explanations (Spark scores + Mistral text), only new/changed claims
  4. Mistral Studio: 6 agents with the CLE connector and handoffs
  5. CAI jobs in THIS project: hc-fraud-workflow-worker, hc-fraud-llm-analysis, hc-fraud-ask-data
  6. start the workflow worker (unless one is already active on the deployment)
"""
import argparse
import json
import os
import subprocess
import sys
import time

try:
    ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
except NameError:  # CAI job kernels have no __file__; cwd is the project root
    ROOT = os.environ.get("HC_PROJECT_ROOT", os.getcwd())
sys.path[:0] = [ROOT, os.path.join(ROOT, "cai"), os.path.join(ROOT, "dags"), os.path.join(ROOT, "cde_jobs")]
PY = sys.executable
REQUIRED = ["CDE_DE_ENDPOINT", "CDE_AWC_ENDPOINT", "CDE_AWC_CLIENT_ID", "CDE_AWC_CLIENT_SECRET", "MISTRAL_API_KEY"]
DEPLOYMENT = os.environ.setdefault("HC_WF_DEPLOYMENT", "hc-fraud-cai")
RUNTIME_MATCH = ("Python 3.14", "PBJ Workbench")
JOBS = [
    {"name": "hc-fraud-workflow-worker", "script": "cai/jobs/run_worker.py", "arguments": "", "cpu": 2, "memory": 6,
     "timeout": 43200, "kill_on_timeout": True, "environment": {"HC_WF_DEPLOYMENT": DEPLOYMENT}},
    {"name": "hc-fraud-llm-analysis", "script": "cai/jobs/run_llm_analysis.py", "arguments": "", "cpu": 1,
     "memory": 2, "timeout": 1800},
    {"name": "hc-fraud-ask-data", "script": "cai/jobs/run_ask_data.py", "arguments": "", "cpu": 1, "memory": 2,
     "timeout": 1800},
]


def step(n, msg):
    print(f"\n[setup] {n}/6 {msg}", flush=True)


def sh(args, **kw):
    print("[setup]   $ " + " ".join(a if " " not in a else repr(a) for a in args[1:]), flush=True)
    return subprocess.run(args, cwd=ROOT, **kw)


# --------------------------------------------------------------------------- CAI API from inside the project
def cai_api():
    """CAI API v2 client for the CURRENT project. Tries, in order:
    1. CAI_API_KEY (a user API key: User Settings -> API Keys) on CAI_URL or the workbench domain
    2. the injected CDSW_APIV2_KEY on the internal API address (CDSW_API_URL), which avoids the Knox gateway
    3. the injected CDSW_APIV2_KEY on the workbench domain
    """
    import requests
    domain = (os.environ.get("CAI_URL") or (f"https://{os.environ['CDSW_DOMAIN']}" if os.environ.get("CDSW_DOMAIN")
                                            else "")).rstrip("/")
    internal = os.environ.get("CDSW_API_URL", "").split("/api/")[0].rstrip("/")
    candidates = []
    if os.environ.get("CAI_API_KEY") and domain:
        candidates.append(("CAI_API_KEY", domain, os.environ["CAI_API_KEY"]))
    if os.environ.get("CDSW_APIV2_KEY"):
        if internal:
            candidates.append(("CDSW_APIV2_KEY @ internal API", internal, os.environ["CDSW_APIV2_KEY"]))
        if domain:
            candidates.append(("CDSW_APIV2_KEY @ workbench domain", domain, os.environ["CDSW_APIV2_KEY"]))
    tried = []
    for label, host, key in candidates:
        H = {"Authorization": f"Bearer {key}"}
        try:
            r = requests.get(f"{host}/api/v2/runtimes", headers=H, params={"page_size": 1}, timeout=30)
        except requests.RequestException as e:
            tried.append(f"{label}: {type(e).__name__}")
            continue
        if r.ok:
            print(f"[setup]   CAI API via {label}")
            base = host + "/api/v2"

            def call(method, path, ok=(200, 201, 204), _H=H, _base=base, **kw):
                resp = requests.request(method, _base + path, headers=_H, timeout=60, **kw)
                if resp.status_code not in ok:
                    raise RuntimeError(f"CAI {method} {path} -> {resp.status_code}: {resp.text[:300]}")
                return resp.json() if resp.content else {}
            return call
        tried.append(f"{label}: HTTP {r.status_code}")
    raise RuntimeError("CAI API not reachable from this session (" + "; ".join(tried or ["no credentials"]) + "). "
                       "Add CAI_API_KEY (CAI > User Settings > API Keys) as an environment variable and re-run.")


def project_id(call):
    pid = os.environ.get("CDSW_PROJECT_ID", "")
    if pid and "-" in pid:
        return pid
    name = os.environ.get("CDSW_PROJECT") or os.environ.get("CAI_PROJECT")
    for p in call("GET", "/projects", params={"page_size": 100, "search_filter": json.dumps({"name": name})})["projects"]:
        if p["name"] == name:
            return p["id"]
    raise RuntimeError(f"could not determine the current project (CDSW_PROJECT={name!r})")


def runtime(call):
    rts = call("GET", "/runtimes", params={"page_size": 100})["runtimes"]
    m = [r for r in rts if r["kernel"] == RUNTIME_MATCH[0] and r["editor"] == RUNTIME_MATCH[1]]
    m.sort(key=lambda r: "marketplace" not in r["image_identifier"])
    if not m:
        raise RuntimeError(f"no runtime {RUNTIME_MATCH} available")
    return m[0]["image_identifier"]


# --------------------------------------------------------------------------- steps
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--load-data", action="store_true", help="(re)load the 10k demo data into CDE / Iceberg")
    ap.add_argument("--no-worker", action="store_true", help="do not start the workflow worker job")
    a = ap.parse_args([x for x in sys.argv[1:] if x.startswith("--")])

    missing = [k for k in REQUIRED if not os.environ.get(k)]
    if missing:
        sys.exit(f"[setup] missing project environment variables: {missing}")
    print(f"[setup] project root {ROOT} · python {sys.version.split()[0]} · workflow deployment {DEPLOYMENT}")

    import bootstrap
    bootstrap.write_cde_config()
    bootstrap.install_clients()
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in (bootstrap.PYLIB, os.environ.get("PYTHONPATH", "")) if p),
           "PIP_USER": "0"}

    step(1, "CDE: files resource + Spark jobs")
    if sh([PY, "cde_jobs/cde_deploy.py", "deploy"], env=env).returncode:
        sys.exit("[setup] CDE deploy failed")

    step(2, "data: 10k claims, rules, Iceberg tables")
    need = a.load_data
    if not need:
        try:
            s = bootstrap.get_spark()
            need = (not s.catalog.tableExists("healthcare.gold_fraud_cases")
                    or s.table("healthcare.gold_fraud_cases").count() == 0)
        except Exception as e:  # noqa: BLE001
            print(f"[setup]   could not inspect the lakehouse ({str(e)[:120]}); loading data")
            need = True
    if need:
        from hc_fraud_local import cde_api
        for sess in cde_api.call("GET", "/sessions", params={"limit": 100})["sessions"]:
            if sess["name"].startswith(bootstrap.SESSION) and sess["status"] in ("RUNNING", "STARTING"):
                cde_api.call("POST", f"/sessions/{sess['id']}/cancel", ok=(200, 202, 204))
                print(f"[setup]   cancelled Spark session {sess['name']} (it would block the CDE batch jobs)")
        for job in ("hc_fraud_load", "hc_fraud_full"):
            if sh([PY, "cde_jobs/cde_deploy.py", "run", job], env=env).returncode:
                sys.exit(f"[setup] CDE job {job} failed")
    else:
        print("[setup]   lakehouse already has the demo data (use --load-data to reload)")

    step(3, "Mistral explanations (Spark scores, Mistral text; only new/changed claims)")
    import mistral_agent
    rc = sh([PY, "cde_jobs/hc_fraud_llm.py", "--connect", "cai", "--mode", "endpoint", "--hybrid", "--model",
             mistral_agent.MODEL, "--parallelism", "8", "--endpoint-url", mistral_agent.API + "/v1/chat/completions"],
            env={**env, "LLM_API_KEY": mistral_agent._key()}).returncode
    if rc:
        sys.exit("[setup] LLM analysis failed")
    # baseline snapshot for the Spark-only reset job (hc_fraud_reset); refuses unless the data is at the baseline
    sh([PY, "cde_jobs/hc_fraud_pipeline.py", "--connect", "cai", "--step", "snapshot"], env=env)

    step(4, "Mistral Studio agents (CLE connector, handoffs)")
    mistral_agent.deploy()

    step(5, "CAI jobs in this project")
    call = cai_api()
    pid, rt = project_id(call), runtime(call)
    existing = {j["name"]: j for j in call("GET", f"/projects/{pid}/jobs", params={"page_size": 100})["jobs"]}
    for spec in JOBS:
        body = {**spec, "runtime_identifier": rt}
        if spec["name"] in existing:
            upd = {**body, **({"environment": json.dumps(body["environment"])} if "environment" in body else {})}
            call("PATCH", f"/projects/{pid}/jobs/{existing[spec['name']]['id']}", json=upd)
            print(f"[setup]   updated job {spec['name']}")
        else:
            j = call("POST", f"/projects/{pid}/jobs", json=body)
            existing[spec["name"]] = j
            print(f"[setup]   created job {spec['name']}")

    step(6, f"workflow worker on deployment {DEPLOYMENT}")
    from mistral_workflows import client
    active = client.worker_status(DEPLOYMENT).get("active_worker_count") or 0
    if a.no_worker:
        print("[setup]   skipped (--no-worker)")
    elif active:
        print(f"[setup]   {active} worker(s) already active on {DEPLOYMENT}; not starting another")
    else:
        job = existing["hc-fraud-workflow-worker"]
        call("POST", f"/projects/{pid}/jobs/{job['id']}/runs", json={})
        for _ in range(30):
            time.sleep(10)
            if (client.worker_status(DEPLOYMENT).get("active_worker_count") or 0) > 0:
                print(f"[setup]   worker active on {DEPLOYMENT}")
                break
        else:
            print("[setup]   worker not active yet; check: python cai/deploy_cai.py worker-log")

    print("\n[setup] done. Next: python demo/demo.py preflight   (the Console runs where Python 3.14 + a browser are)")


class _Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, x):
        for st in self.streams:
            st.write(x)
        return len(x)

    def flush(self):
        for st in self.streams:
            st.flush()


def _ship_log(text):
    """CAI job logs are not readable via the API here: keep a copy in the CDE files resource."""
    try:
        from hc_fraud_local import cde_api
        res = cde_api.find("resources", "hc_fraud_pipeline")
        if res:
            cde_api.call("PUT", f"/resources/{res['id']}/cai_logs/hc-fraud-setup.log", data=text.encode(),
                         headers={"Content-Type": "application/octet-stream"})
    except Exception:  # noqa: BLE001
        pass


if __name__ == "__main__":
    import io
    import traceback
    _buf = io.StringIO()
    sys.stdout = _Tee(sys.__stdout__, _buf)
    rc = 0
    try:
        main()
    except SystemExit as e:
        if e.code not in (0, None):
            print(e.code if isinstance(e.code, str) else f"[setup] exit {e.code}")
            rc = 1
    except BaseException:  # noqa: BLE001
        traceback.print_exc(file=sys.stdout)
        rc = 1
    finally:
        _ship_log(_buf.getvalue())
    if rc:   # SystemExit(0) in a CAI job kernel counts as a failure: raise only on a real error
        raise SystemExit(rc)
