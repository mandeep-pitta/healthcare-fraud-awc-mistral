#!/usr/bin/env python3
"""Idempotent deploy of the healthcare fraud pipeline as CDE jobs (via the CDE jobs API).

  python cde_deploy.py deploy            # resource + upload + create/update jobs
  python cde_deploy.py run <job_name>    # trigger a run, wait, print [check] lines from the driver log
  python cde_deploy.py pipeline          # load -> silver -> gold -> explain, stop on first failure
  python cde_deploy.py every 60          # run hc_fraud_incremental every 60 minutes (Ctrl+C to stop)
"""
import sys, time, os, requests
from cde.config import Config
from cde import session as S

RESOURCE = "hc_fraud_pipeline"
SCRIPT = "hc_fraud_pipeline.py"
COMPUTE = "goes02-cde-cde-compute"
CONF = {"spark.sql.catalog.harmony_catalog.warehouse": "harmonycatalog"}
JOBS = {
    "hc_fraud_silver":      ["--step", "silver"],
    "hc_fraud_gold":        ["--step", "gold"],
    "hc_fraud_explain":     ["--step", "explain"],
    "hc_fraud_incremental": ["--step", "incremental", "--n", "200", "--corrections", "5"],
    "hc_fraud_full":        ["--step", "all"],
}

cfg = Config()
BASE = cfg.get("de-endpoint").rstrip("/") + "/api/v1"


def h():
    return {"Authorization": f"Bearer {S.CDEChannelBuilder.getCDEToken(config=cfg)}"}


def call(method, path, ok=(200, 201, 204), **kw):
    r = requests.request(method, BASE + path, headers={**h(), **kw.pop("headers", {})}, timeout=60, **kw)
    if r.status_code not in ok:
        raise SystemExit(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
    try:
        return r.json()
    except ValueError:
        return r.text


def find(kind, name):
    off = 0
    while True:
        page = call("GET", f"/{kind}", params={"limit": 100, "offset": off})
        for item in page.get(kind, []):
            if item.get("name") == name:
                return item
        if not page.get("meta", {}).get("hasNext"):
            return None
        off += 100


def deploy():
    res = find("resources", RESOURCE)
    if not res:
        res = call("POST", "/resources", json={"name": RESOURCE, "type": "files",
                                               "retentionPolicy": "keep_indefinitely"})
        print(f"[resource] created {RESOURCE}")
    rid = res["id"]
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), SCRIPT), "rb") as f:
        call("PUT", f"/resources/{rid}/{SCRIPT}", data=f.read(),
             headers={"Content-Type": "application/octet-stream"})
    print(f"[resource] uploaded {SCRIPT} to {RESOURCE} ({rid})")

    for name, args in JOBS.items():
        spark = {"file": {"resourceId": rid, "resourceName": RESOURCE, "path": SCRIPT},
                 "args": args, "conf": CONF,
                 "driverMemory": "1g", "driverCores": 1, "executorMemory": "2g", "executorCores": 1}
        body = {"type": "spark", "computeId": COMPUTE, "retentionPolicy": "keep_indefinitely",
                "mounts": [{"resourceId": rid, "resourceName": RESOURCE}], "spark": spark,
                "description": f"Healthcare fraud pipeline: {' '.join(args)}"}
        job = find("jobs", name)
        if job:
            call("PATCH", f"/jobs/{job['id']}", json={k: v for k, v in body.items() if k != "type"})
            print(f"[job] updated {name} args={args}")
        else:
            call("POST", "/jobs", json={"name": name, **body})
            print(f"[job] created {name} args={args}")


def run(job_name, timeout_s=1500):
    job = find("jobs", job_name) or sys.exit(f"job {job_name} not found")
    r = call("POST", "/runs", json={"jobId": job["id"], "computeId": COMPUTE})
    rid = r.get("id") or r.get("runId")
    print(f"[run] {job_name} run id={rid}")
    t0, state = time.time(), None
    while time.time() - t0 < timeout_s:
        info = call("GET", f"/runs/{rid}")
        st = info.get("status") or info.get("state")
        if st != state:
            print(f"[run] {int(time.time() - t0)}s status={st}")
            state = st
        if str(st).lower() in ("succeeded", "failed", "killed", "cancelled", "canceled", "error"):
            break
        time.sleep(15)
    for log_type in ("driver/stdout", "driver/stderr"):
        r = requests.get(f"{BASE}/runs/{rid}/logs", headers=h(), params={"type": log_type}, timeout=60)
        text = r.text if r.ok else ""
        keep = [l for l in text.splitlines()
                if l.startswith(("[", "=====")) or "Error" in l or "Exception" in l]
        if keep:
            print(f"----- {log_type} (key lines) -----")
            print("\n".join(keep[-60:]))
    return state


PIPELINE = ["load_healthcare_csv", "hc_fraud_silver", "hc_fraud_gold", "hc_fraud_explain"]


def pipeline(jobs=PIPELINE):
    """Run CDE jobs in order, stopping at the first one that does not succeed (local DAG equivalent)."""
    t0 = time.time()
    for i, job in enumerate(jobs, 1):
        print(f"\n########## [{i}/{len(jobs)}] {job} ##########")
        state = run(job)
        if str(state).lower() != "succeeded":
            print(f"\n[pipeline] STOPPED: {job} ended with {state}; later jobs not run: {jobs[i:]}")
            return False
    print(f"\n[pipeline] all {len(jobs)} jobs succeeded in {int(time.time() - t0)}s")
    return True


def every(minutes, job="hc_fraud_incremental"):
    """Run a job every N minutes (local schedule equivalent of the hourly DAG). Ctrl+C to stop."""
    while True:
        run(job)
        print(f"[every] next {job} in {minutes} min (Ctrl+C to stop)")
        time.sleep(minutes * 60)


if __name__ == "__main__":
    cmd = sys.argv[1:2]
    if cmd == ["deploy"]:
        deploy()
    elif cmd == ["run"] and len(sys.argv) == 3:
        sys.exit(0 if str(run(sys.argv[2])).lower() == "succeeded" else 1)
    elif cmd == ["pipeline"]:
        sys.exit(0 if pipeline() else 1)
    elif cmd == ["every"] and len(sys.argv) == 3:
        every(int(sys.argv[2]))
    else:
        sys.exit(__doc__)
