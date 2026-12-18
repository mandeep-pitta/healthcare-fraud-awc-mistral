#!/usr/bin/env python3
"""Demo control for the healthcare fraud + Mistral SIU command center.

  python demo/demo.py preflight     # GO / NO-GO checklist (run 30 min before and again 5 min before the demo)
  python demo/demo.py reset         # back to the baseline with one CDE job (hc_fraud_reset); --llm: old Mistral path
  python demo/demo.py up            # (re)start the Fraud Case Console (http://127.0.0.1:8501); always a fresh process
  python demo/demo.py rehearse      # full workflow run with automatic approvals (reviewer "rehearsal")
  python demo/demo.py down          # stop worker + Console, cancel the Spark session (frees CDE capacity)

Uses ~/.cde, ~/.mistral/api_key and (optionally) ~/.cai/inference_token. Never prints secrets.
"""
import os
import subprocess
import sys
import time
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [REPO, os.path.join(REPO, "cai"), os.path.join(REPO, "dags"), os.path.join(REPO, "cde_jobs")]
PY = sys.executable
LOGS = os.path.join(os.path.expanduser("~"), ".hc_fraud_demo")
CONSOLE_PORT = int(os.environ.get("HC_CONSOLE_PORT", "8501"))
SQL_ENV = {"SQL_LLM_URL": os.environ.get("SQL_LLM_URL", "https://goes02-inference-caii.goes02-inference.demos."
                          "cloudera-labs.com/namespaces/c00k-goes02-infer-859422-serving-default/endpoints/"
                          "llama-3-sqlcoder-8b/openai/v1"),
           "SQL_LLM_MODEL": os.environ.get("SQL_LLM_MODEL", "defog/llama-3-sqlcoder-8b")}
BASELINE = {"silver_claims": 10000, "cases": 1604}

ok_all = True


def check(label, ok, detail="", warn=False):
    global ok_all
    mark = "✅" if ok else ("⚠️ " if warn else "❌")
    if not ok and not warn:
        ok_all = False
    print(f"  {mark} {label}" + (f"  ({detail})" if detail else ""))
    return ok


def procs(pattern):
    out = subprocess.run(["pgrep", "-f", pattern], capture_output=True, text=True).stdout.split()
    return [p for p in out if p != str(os.getpid())]


# --------------------------------------------------------------------------- preflight
def preflight():
    print("\nPLATFORM")
    from hc_fraud_local import cde_api
    import mistral_agent
    import requests
    try:
        jobs = {j: cde_api.find("jobs", j) for j in ("hc_fraud_full", "hc_fraud_incremental", "hc_fraud_llm")}
        check("CDE jobs API + jobs deployed", all(jobs.values()), ", ".join(k for k, v in jobs.items() if v))
        busy = [r for r in cde_api.call("GET", "/runs", params={"limit": 40})["runs"]
                if r.get("status") in ("STARTING", "RUNNING", "PENDING")]
        check("CDE compute free", len(busy) <= 1, f"{len(busy)} active run(s): " +
              ", ".join(f"{r.get('jobName')}/{r.get('user')}" for r in busy[:4]), warn=True)
        sess = [s for s in cde_api.call("GET", "/sessions", params={"limit": 100})["sessions"]
                if s["name"].startswith("hc-fraud-cai") and s["status"] in ("RUNNING", "STARTING")]
        check("Spark Connect session", True, f"{sess[0]['name']} {sess[0]['status']}" if sess else
              "none yet: created on first use (~1 min)")
    except Exception as e:  # noqa: BLE001
        check("CDE reachable", False, str(e)[:120])
    try:
        H = {"Authorization": f"Bearer {mistral_agent._key()}"}
        models = [m["id"] for m in requests.get(mistral_agent.API + "/v1/models", headers=H, timeout=30).json()["data"]]
        check("Mistral platform + model", mistral_agent.MODEL in models, mistral_agent.MODEL)
        names = {a["name"] for a in mistral_agent._list_agents()}
        team = [t["name"] for t in mistral_agent.TEAM.values()]
        check("Studio agents (6)", all(n in names for n in team), f"{sum(n in names for n in team)}/{len(team)}")
        wfs = {w["name"] for w in requests.get(mistral_agent.API + "/v1/workflows", headers=H, timeout=30).json()["workflows"]}
        check("Studio workflows registered", {"hc-fraud-prepayment-investigation", "hc-fraud-provider-case"} <= wfs)
        from mistral_workflows import client
        running = [r for r in client.runs(10) if r["status"] == "RUNNING"]
        check("No workflow run in flight", not running, f"{len(running)} running", warn=True)
        conv = requests.post(mistral_agent.API + "/v1/conversations", headers={**H, "Content-Type": "application/json"},
                             timeout=120, json={"model": mistral_agent.MODEL, "store": False, "inputs":
                                                "Count rows in harmonycatalog.healthcare.gold_fraud_cases. Number only.",
                                                "tools": [mistral_agent.CONNECTOR_TOOL]})
        check("CLE connector answers", conv.ok, f"HTTP {conv.status_code}")
    except Exception as e:  # noqa: BLE001
        check("Mistral reachable", False, str(e)[:120])

    print("\nDATA")
    try:
        import bootstrap
        s = bootstrap.get_spark()
        n_claims = s.table("healthcare.silver_claims").count()
        n_cases = s.table("healthcare.gold_fraud_cases").count()
        llm = s.sql("SELECT count(*) n, sum(CASE WHEN status='ok' THEN 1 ELSE 0 END) ok, "
                    "max(model_name) m FROM healthcare.fraud_llm_analysis").first()
        reviews = s.table("healthcare.fraud_case_reviews").count()
        check("Baseline claims (10,000)", n_claims == BASELINE["silver_claims"], f"{n_claims:,}")
        check("Flagged cases (1,604)", n_cases == BASELINE["cases"], f"{n_cases:,}")
        check("Mistral explanations complete", llm["n"] == n_cases and llm["ok"] == llm["n"],
              f"{llm['ok']}/{llm['n']} ok, {llm['m']}")
        check("Decisions cleared", reviews == 0, f"{reviews} review rows", warn=True)
    except Exception as e:  # noqa: BLE001
        check("Lakehouse via Spark Connect", False, str(e)[:160])

    print("\nLOCAL")
    from mistral_workflows import client as wfc
    ws = wfc.worker_status()
    check(f"Workflow worker on deployment {wfc.DEPLOYMENT}", (ws.get("active_worker_count") or 0) > 0,
          f"{ws.get('active_worker_count', 0)} active" + ("" if wfc.DEPLOYMENT != "hc-fraud-cai" else
          " (CAI job hc-fraud-workflow-worker; start: python cai/deploy_cai.py start-worker)"))
    in_cai = bool(os.environ.get("CDSW_PROJECT_ID") or os.environ.get("CDSW_ENGINE_ID"))
    hint = ("informational in CAI: the Console runs on the presenter's machine" if in_cai
            else "python demo/demo.py up")
    try:
        code = urllib.request.urlopen(f"http://127.0.0.1:{CONSOLE_PORT}/", timeout=10).status
        check(f"Console http://127.0.0.1:{CONSOLE_PORT}", code == 200, warn=in_cai)
    except Exception:  # noqa: BLE001
        check(f"Console http://127.0.0.1:{CONSOLE_PORT}", False, hint, warn=in_cai)
    print("\n" + ("🟢 GO" if ok_all else "🔴 NO-GO: fix the ❌ items above") + "\n")
    return ok_all


# --------------------------------------------------------------------------- reset
def reset():
    """Back to the demo baseline with ONE CDE job (hc_fraud_reset, Spark only, no LLM calls):
    silver/gold/explanations from bronze, Mistral explanations restored from the saved baseline, investigator and
    agent-workflow decisions cleared, old workflow runs hidden in the Console. `reset --llm` uses the older path that
    re-asks Mistral for changed explanations (needed only if the baseline snapshot is missing)."""
    t0 = time.time()
    from hc_fraud_local import cde_api
    for sess in cde_api.call("GET", "/sessions", params={"limit": 100})["sessions"]:
        if sess["name"].startswith("hc-fraud-cai") and sess["status"] in ("RUNNING", "STARTING", "PENDING"):
            cde_api.call("POST", f"/sessions/{sess['id']}/cancel", ok=(200, 202, 204))
            print(f"[reset] cancelled Spark session {sess['name']} (a live session blocks CDE batch jobs)")
    if "--llm" not in sys.argv:
        print("[reset] CDE job hc_fraud_reset (Spark only)")
        if subprocess.run([PY, os.path.join(REPO, "cde_jobs", "cde_deploy.py"), "run", "hc_fraud_reset"]).returncode:
            sys.exit("[reset] hc_fraud_reset failed (if the job is missing: python cde_jobs/cde_deploy.py deploy)")
    else:
        _reset_with_llm()
    if procs(f"streamlit run cai/app/app.py --server.port {CONSOLE_PORT}"):
        print("[reset] restarting the Console (the Spark session was replaced)")
        up()
    print(f"[reset] done in {int(time.time() - t0)}s")


def _reset_with_llm():
    print("[reset] 1/3 CDE hc_fraud_full (silver + gold back to the 10k baseline)")
    if subprocess.run([PY, os.path.join(REPO, "cde_jobs", "cde_deploy.py"), "run", "hc_fraud_full"]).returncode:
        sys.exit("[reset] hc_fraud_full failed")
    print("[reset] 2/3 clearing investigator decisions and workflow run reports")
    import bootstrap
    s = bootstrap.get_spark()
    for t in ("healthcare.fraud_case_reviews", "healthcare.fraud_workflow_runs"):
        if s.catalog.tableExists(t):
            s.sql(f"DELETE FROM {t} WHERE true")
    s.sql("CREATE TABLE IF NOT EXISTS healthcare.demo_resets (reset_at timestamp, reset_epoch bigint, source string) "
          "USING iceberg")
    s.sql("INSERT INTO healthcare.demo_resets SELECT current_timestamp(), unix_timestamp(), 'demo.py reset --llm'")
    print("[reset] 3/3 Mistral explanations: drop test claims, refresh changed ones (can take ~10 min)")
    import mistral_agent
    # works on a laptop (~/.mistral/api_key) and in a CAI session (MISTRAL_API_KEY env, clients in bootstrap.PYLIB)
    env = {**os.environ, "LLM_API_KEY": mistral_agent._key(), "PIP_USER": "0",
           "PYTHONPATH": os.pathsep.join(p for p in (bootstrap.PYLIB, os.environ.get("PYTHONPATH", "")) if p)}
    rc = subprocess.run([PY, os.path.join(REPO, "cde_jobs", "hc_fraud_llm.py"), "--connect", "cai", "--mode", "endpoint",
                         "--hybrid", "--model", mistral_agent.MODEL, "--parallelism", "8", "--endpoint-url",
                         mistral_agent.API + "/v1/chat/completions"], env=env).returncode
    if rc:
        sys.exit("[reset] LLM refresh failed")


# --------------------------------------------------------------------------- up / down
def up():
    os.makedirs(LOGS, exist_ok=True)
    env = {**os.environ, **SQL_ENV, "PYTHONUNBUFFERED": "1"}
    if os.environ.get("HC_LOCAL_WORKER") != "1":
        print("[up] workflow worker: hosted in Cloudera AI (job hc-fraud-workflow-worker); set HC_LOCAL_WORKER=1 "
              "to run one on this machine instead")
    elif not procs("mistral_workflows/run.py worker"):
        subprocess.Popen(["caffeinate", "-i", PY, os.path.join(REPO, "mistral_workflows", "run.py"), "worker"],
                         stdout=open(os.path.join(LOGS, "worker.log"), "w"), stderr=subprocess.STDOUT, env=env,
                         cwd=REPO, start_new_session=True)
        print("[up] workflow worker started (log ~/.hc_fraud_demo/worker.log)")
    else:
        print("[up] workflow worker already running")
    console = procs(f"streamlit run cai/app/app.py --server.port {CONSOLE_PORT}")
    if console:  # always restart: a long-running Console keeps old code and a client of a replaced Spark session
        for p in console:
            subprocess.run(["kill", p])
        time.sleep(2)
    subprocess.Popen(["caffeinate", "-i", PY, "-m", "streamlit", "run", "cai/app/app.py", "--server.port",
                      str(CONSOLE_PORT), "--server.address", "127.0.0.1", "--server.headless", "true",
                      "--browser.gatherUsageStats", "false"], stdout=open(os.path.join(LOGS, "console.log"), "w"),
                     stderr=subprocess.STDOUT, env=env, cwd=REPO, start_new_session=True)
    print(f"[up] Console {'restarted' if console else 'started'} → http://127.0.0.1:{CONSOLE_PORT}")
    time.sleep(8)


def down():
    for pat in ("mistral_workflows/run.py worker", "streamlit run cai/app/app.py"):
        for _ in range(3):   # the caffeinate wrapper and its python child are separate processes
            left = procs(pat)
            if not left:
                break
            for p in left:
                subprocess.run(["kill", p], capture_output=True)
            time.sleep(2)
    print("[down] worker + Console stopped")
    from hc_fraud_local import cde_api
    for s in cde_api.call("GET", "/sessions", params={"limit": 100})["sessions"]:
        if s["name"].startswith("hc-fraud-cai") and s["status"] in ("RUNNING", "STARTING"):
            cde_api.call("POST", f"/sessions/{s['id']}/cancel", ok=(200, 202, 204))
            print(f"[down] cancelled Spark session {s['name']}")


# --------------------------------------------------------------------------- rehearse
def rehearse(new_claims=200):
    from mistral_workflows import client
    eid = client.start(new_claims, investigate_top=3, approval_timeout_minutes=30)
    print(f"[rehearse] started {eid[-12:]}")
    t0, last = time.time(), None
    while True:
        s = client.status(eid)
        live = client.live_state(eid) if s["status"] == "RUNNING" else {}
        phase = live.get("phase") or s["status"]
        if phase != last:
            print(f"[rehearse] {int(time.time() - t0):4d}s  {phase}")
            last = phase
        if s["status"] != "RUNNING":
            break
        if "awaiting SIU approval" in phase:
            for pid, c in (live.get("cases") or {}).items():
                if c["claim_id"] not in (live.get("decisions") or {}):
                    dec = "REFERRED_SIU" if c.get("verdict") == "PASS" else "NEEDS_INFO"
                    client.send_review(eid, c["claim_id"], dec, note="rehearsal auto-decision", reviewer="rehearsal")
                    rounds = " → ".join(h["verdict"] for h in c.get("history", []))
                    print(f"[rehearse]        {pid} {c['claim_id']}: compliance {rounds} → {dec}")
        time.sleep(15)
    r = s.get("result") or {}
    r = r.get("result", r)
    print(f"[rehearse] {s['status']} in {int(time.time() - t0)}s · flagged {r.get('flagged')} · held "
          f"${(r.get('amount_held') or 0):,.0f}")
    print("\n" + (r.get("brief") or "(no brief)"))
    return s["status"] == "COMPLETED"


if __name__ == "__main__":
    cmd = (sys.argv[1:2] or ["preflight"])[0]
    fn = {"preflight": preflight, "reset": reset, "up": up, "down": down, "rehearse": rehearse}.get(cmd)
    if not fn:
        sys.exit(__doc__)
    res = fn()
    sys.exit(0 if res in (None, True) else 1)
