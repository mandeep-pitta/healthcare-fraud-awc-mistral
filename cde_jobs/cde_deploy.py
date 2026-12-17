#!/usr/bin/env python3
"""Deploy and run the healthcare fraud pipeline as CDE jobs (CDE 2.0 jobs API, needs only `requests`).

  python cde_jobs/cde_deploy.py deploy             # resource + upload code/data + create/update all jobs
  python cde_jobs/cde_deploy.py run <job_name>     # run one job, wait, print its [check] lines
  python cde_jobs/cde_deploy.py pipeline           # load -> silver -> gold -> explain -> llm, stop on failure
  python cde_jobs/cde_deploy.py every 60           # hc_fraud_incremental then hc_fraud_llm every 60 minutes

Credentials: ~/.cde/config.yaml + ~/.cde/credentials, or CDE_* env vars (see dags/hc_fraud_local/cde_api.py).
"""
import os
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "dags"))
from hc_fraud_local import cde_api  # noqa: E402

RESOURCE = "hc_fraud_pipeline"
COMPUTE = os.environ.get("HC_CDE_COMPUTE", "goes02-cde-cde-compute")
CONF = {f"spark.sql.catalog.{os.environ.get('HC_SPARK_CATALOG', 'harmony_catalog')}.warehouse":
        os.environ.get("HC_CATALOG_WAREHOUSE", "harmonycatalog")}
FILES = {  # resource path -> repo path
    "hc_fraud_pipeline.py": "cde_jobs/hc_fraud_pipeline.py",
    "hc_fraud_llm.py": "cde_jobs/hc_fraud_llm.py",
    "data/patients_10k.csv": "data/patients_10k.csv",
    "data/providers_10k.csv": "data/providers_10k.csv",
    "data/claims_10k.csv": "data/claims_10k.csv",
}
JOBS = {  # job name -> (application file, args)
    "hc_fraud_load":        ("hc_fraud_pipeline.py", ["--step", "load"]),
    "hc_fraud_silver":      ("hc_fraud_pipeline.py", ["--step", "silver"]),
    "hc_fraud_gold":        ("hc_fraud_pipeline.py", ["--step", "gold"]),
    "hc_fraud_explain":     ("hc_fraud_pipeline.py", ["--step", "explain"]),
    "hc_fraud_llm":         ("hc_fraud_llm.py", ["--mode", "mock", "--parallelism", "8"]),
    "hc_fraud_incremental": ("hc_fraud_pipeline.py", ["--step", "incremental", "--n", "200", "--corrections", "5"]),
    "hc_fraud_full":        ("hc_fraud_pipeline.py", ["--step", "all"]),
    "hc_fraud_reset":       ("hc_fraud_pipeline.py", ["--step", "reset"]),   # demo baseline, Spark only
}
PIPELINE = ["hc_fraud_load", "hc_fraud_silver", "hc_fraud_gold", "hc_fraud_explain", "hc_fraud_llm"]


def deploy():
    res = cde_api.find("resources", RESOURCE)
    if not res:
        res = cde_api.call("POST", "/resources", json={"name": RESOURCE, "type": "files",
                                                       "retentionPolicy": "keep_indefinitely"})
        print(f"[resource] created {RESOURCE}")
    rid = res["id"]
    for dest, src in FILES.items():
        with open(os.path.join(REPO, src), "rb") as f:
            cde_api.call("PUT", f"/resources/{rid}/{dest}", data=f.read(),
                         headers={"Content-Type": "application/octet-stream"})
        print(f"[resource] uploaded {src} -> {RESOURCE}/{dest}")

    for name, (app, args) in JOBS.items():
        spark = {"file": {"resourceId": rid, "resourceName": RESOURCE, "path": app}, "args": args, "conf": CONF,
                 "driverMemory": "1g", "driverCores": 1, "executorMemory": "2g", "executorCores": 1}
        body = {"computeId": COMPUTE, "retentionPolicy": "keep_indefinitely",
                "mounts": [{"resourceId": rid, "resourceName": RESOURCE}], "spark": spark,
                "description": f"Healthcare fraud pipeline: {app} {' '.join(args)}"}
        job = cde_api.find("jobs", name)
        if job:
            cde_api.call("PATCH", f"/jobs/{job['id']}", json=body)
            print(f"[job] updated {name}: {app} {args}")
        else:
            cde_api.call("POST", "/jobs", json={"name": name, "type": "spark", **body})
            print(f"[job] created {name}: {app} {args}")


def run(job_name, timeout=1800):
    run_id = cde_api.trigger_run(job_name, COMPUTE)
    print(f"[run] {job_name} run id={run_id}")
    state = cde_api.wait_run(run_id, timeout=timeout)
    for line in cde_api.run_log_lines(run_id):
        print(line)
    return state


def pipeline(jobs=PIPELINE):
    t0 = time.time()
    for i, job in enumerate(jobs, 1):
        print(f"\n########## [{i}/{len(jobs)}] {job} ##########")
        state = run(job)
        if state.lower() != "succeeded":
            print(f"\n[pipeline] STOPPED: {job} ended with {state}; not run: {jobs[i:]}")
            return False
    print(f"\n[pipeline] all {len(jobs)} jobs succeeded in {int(time.time() - t0)}s")
    return True


def every(minutes):
    while True:
        pipeline(["hc_fraud_incremental", "hc_fraud_llm"])
        print(f"[every] next run in {minutes} min (Ctrl+C to stop)")
        time.sleep(minutes * 60)


if __name__ == "__main__":
    cmd = sys.argv[1:2]
    if cmd == ["deploy"]:
        deploy()
    elif cmd == ["run"] and len(sys.argv) == 3:
        sys.exit(0 if run(sys.argv[2]).lower() == "succeeded" else 1)
    elif cmd == ["pipeline"]:
        sys.exit(0 if pipeline() else 1)
    elif cmd == ["every"] and len(sys.argv) == 3:
        every(int(sys.argv[2]))
    else:
        sys.exit(__doc__)
