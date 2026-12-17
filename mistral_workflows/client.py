"""Start and follow runs of the Studio workflow `hc-fraud-prepayment-investigation` (used by the Console).

The API key stays server-side (env MISTRAL_API_KEY or ~/.mistral/api_key); nothing is sent to a browser.
"""
import datetime as dt
import os
import sys

import requests

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if os.path.join(REPO, "cai") not in sys.path:
    sys.path.insert(0, os.path.join(REPO, "cai"))
import mistral_agent  # noqa: E402

WORKFLOW = "hc-fraud-prepayment-investigation"
# default: the worker hosted as a Cloudera AI job (cai/jobs/run_worker.py); "hc-fraud-mpitta" = laptop worker
DEPLOYMENT = os.environ.get("HC_WF_DEPLOYMENT", "hc-fraud-cai")
STEPS = [  # parent activities in order (child workflows are shown from the live `state` query)
    ("ingest_new_claims", "Ingest new claims", "CDE job hc_fraud_incremental (Spark rules)"),
    ("explain_new_claims", "Score + explain", "Spark risk score · Mistral explanation"),
    ("triage_new_claims", "Pre-payment triage", "HC Fraud - Triage Lead"),
    ("record_cases", "Record decisions", "Iceberg: fraud_case_reviews + fraud_workflow_runs"),
    ("executive_brief", "Executive brief", "HC Fraud - Executive Briefer"),
]


def _h():
    return {"Authorization": f"Bearer {mistral_agent._key()}"}


def _ts(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def start(new_claims=200, investigate_top=3, approval_timeout_minutes=30):
    r = _client().workflows.execute_workflow(workflow_identifier=WORKFLOW, deployment_name=DEPLOYMENT, input={
        "new_claims": int(new_claims), "investigate_top": int(investigate_top),
        "approval_timeout_minutes": int(approval_timeout_minutes)})
    return getattr(r, "execution_id", None) or r.model_dump().get("execution_id")


def runs(limit=10):
    r = requests.get(mistral_agent.API + "/v1/workflows/runs", headers=_h(), timeout=30)
    r.raise_for_status()
    return [e for e in r.json().get("executions", []) if e.get("workflow_name") == WORKFLOW][:limit]


def status(execution_id):
    """Overall status plus one entry per step: pending / running / completed / failed, with seconds taken."""
    api = mistral_agent.API
    ex = requests.get(f"{api}/v1/workflows/executions/{execution_id}", headers=_h(), timeout=30).json()
    hist = requests.get(f"{api}/v1/workflows/executions/{execution_id}/history", headers=_h(), timeout=60).json()
    events = hist.get("events") or hist.get("history", {}).get("events", [])
    sched, done = {}, {}
    for ev in events:
        t = (ev.get("event_type") or ev.get("eventType") or "").replace("EVENT_TYPE_", "")
        attrs = next((v for k, v in ev.items() if k.lower().endswith("attributes")), {}) or {}
        when = ev.get("event_time") or ev.get("eventTime")
        eid = str(ev.get("event_id") or ev.get("eventId"))
        if t == "ACTIVITY_TASK_SCHEDULED":
            sched[eid] = (attrs.get("activityType", {}).get("name"), when)
        elif t in ("ACTIVITY_TASK_COMPLETED", "ACTIVITY_TASK_FAILED", "ACTIVITY_TASK_TIMED_OUT", "ACTIVITY_TASK_CANCELED"):
            done[str(attrs.get("scheduledEventId"))] = (t.split("_")[-1].lower().replace("out", "timed_out"), when,
                                                        str(attrs.get("failure", {}).get("message", ""))[:300])
    by_name = {}
    for eid, (name, when) in sched.items():
        state, end, err = done.get(eid, ("running", None, ""))
        by_name[name] = {"state": state, "started": when, "ended": end, "error": err}
    overall = ex.get("status")
    steps = []
    for name, title, who in STEPS:
        s = by_name.get(name)
        if not s:
            steps.append({"step": name, "title": title, "who": who, "state": "pending", "seconds": None, "error": ""})
            continue
        state = s["state"]
        if state == "running" and overall in ("CANCELED", "FAILED", "TERMINATED", "TIMED_OUT"):
            state = overall.lower()
        end = _ts(s["ended"]) or (dt.datetime.now(dt.timezone.utc) if state == "running" else None)
        secs = round((end - _ts(s["started"])).total_seconds()) if end and s["started"] else None
        steps.append({"step": name, "title": title, "who": who, "state": state, "seconds": secs, "error": s["error"]})
    return {"execution_id": execution_id, "status": overall, "start_time": ex.get("start_time"),
            "end_time": ex.get("end_time"), "result": ex.get("result"), "steps": steps}


def _client():
    from mistralai.client import Mistral
    return Mistral(api_key=mistral_agent._key(), server_url=mistral_agent.API)


def live_state(execution_id):
    """The parent workflow's `state` query: phase, cases (child workflows), awaiting approvals, decisions, brief."""
    try:
        r = _client().workflows.executions.query_workflow_execution(execution_id=execution_id, name="state")
        d = r.model_dump() if hasattr(r, "model_dump") else r
        return d.get("result", d) if isinstance(d, dict) else d
    except Exception as e:  # noqa: BLE001 - finished runs can no longer be queried on some servers
        return {"error": str(e)[:200]}


def send_review(execution_id, claim_id, decision, note="", reviewer="investigator"):
    """Human-in-the-loop: deliver an SIU decision for one case to the waiting workflow (signal `review`)."""
    _client().workflows.executions.signal_workflow_execution(execution_id=execution_id, name="review", input={
        "claim_id": claim_id, "decision": decision, "note": note, "reviewer": reviewer})


def worker_status(deployment=None):
    """Active worker count of the deployment as seen by the Mistral platform."""
    r = requests.get(f"{mistral_agent.API}/v1/workflows/deployments/{deployment or DEPLOYMENT}", headers=_h(), timeout=30)
    return r.json() if r.ok else {"active_worker_count": 0, "error": r.status_code}
