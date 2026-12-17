"""Healthcare Fraud Investigator: a Mistral agent that queries the Cloudera lakehouse through the CLE MCP connector.

The agent lives on the Mistral platform (visible and usable in the Mistral console). It runs read-only Trino SQL
against harmonycatalog.healthcare through the shared workspace connector `goes02_aws_cle`, so it needs no Spark
session. Our Console, the CAI notebook and the CLI talk to it through the Conversations API.

Configuration (env vars, or files for the key):
  MISTRAL_API_URL     https://api.goes02-mistral-cluster.demos.cloudera-labs.com
  MISTRAL_API_KEY     or the file ~/.mistral/api_key (MISTRAL_API_KEY_FILE)
  MISTRAL_MODEL       mistral-medium-latest
  MISTRAL_CONNECTOR   goes02_aws_cle
  MISTRAL_AGENT_NAME  Healthcare Fraud Investigator

  python cai/mistral_agent.py deploy                  # create/update the agent on the Mistral platform
  python cai/mistral_agent.py ask "question" ...      # one conversation, follow-ups continue it
"""
import json
import os
import sys
import time

import requests

API = os.environ.get("MISTRAL_API_URL", "https://api.goes02-mistral-cluster.demos.cloudera-labs.com").rstrip("/")
MODEL = os.environ.get("MISTRAL_MODEL", "mistral-medium-latest")
CONNECTOR = os.environ.get("MISTRAL_CONNECTOR", "goes02_aws_cle")
AGENT_NAME = os.environ.get("MISTRAL_AGENT_NAME", "Healthcare Fraud Investigator")
# the connector also offers execute_sql, analyze_query, show_roles, ...; the agent only gets what it needs to read
READ_ONLY_TOOLS = ["execute_read_sql", "describe_table", "list_tables", "list_schemas", "explain_query",
                   "show_metadata"]

INSTRUCTIONS = """You are a healthcare payment-integrity (fraud) investigator assistant for a health plan.
You answer ONLY from data you query with the lakehouse connector. Never invent numbers, claim ids or names.

DATA - Trino, catalog harmonycatalog, schema healthcare (always write harmonycatalog.healthcare.<table>):
- gold_fraud_cases: one row per FLAGGED (suspected fraud) claim. Columns: claim_id, patient_id, provider_id,
  provider_name, specialty, provider_state, patient_age, insurance_provider, claim_date, claim_month (first day of
  month), diagnosis_code (ICD-10), procedure_code (CPT), amount (USD, double), status (payer status - NOT the fraud
  flag), fraud_type ('Phantom Billing','Duplicate Claims','Upcoding','Unnecessary Procedures'),
  detection_source ('RULE','LABEL','RULE+LABEL').
- fraud_llm_analysis: per flagged claim, join on claim_id: risk_level ('HIGH','MEDIUM','LOW'), risk_score (0-1),
  recommended_action, confidence, explanation, evidence_json (JSON with days_after_death, identical_copies,
  peer_avg_amount, amount_vs_peer, provider_flagged_claims, provider_total_claims, rule_rationale).
- fraud_case_reviews: investigator decisions, append-only: review_id, claim_id, decision ('CONFIRMED_FRAUD',
  'REFERRED_SIU','NEEDS_INFO','FALSE_POSITIVE'), notes, reviewer, source, reviewed_at. Latest row per claim wins;
  claims without a review are OPEN.
- gold_fraud_detection: EVERY claim (flagged or not) with is_flagged; use it for rates/denominators.
- silver_providers (provider_id, first_name, last_name, specialty, city, state, zip_code),
  silver_patients (patient_id, age, gender, insurance_provider, is_deceased, date_of_death).

FRAUD RULES (how claims were flagged):
- Phantom Billing: claim_date after the patient's date_of_death (or confirmed by the SIU label).
- Duplicate Claims: same patient, provider, date, diagnosis, procedure and amount submitted more than once.
- Upcoding: high-complexity code for a low-acuity diagnosis (e.g. 99215 for E78.2/M54.5, 99285 for R51,
  73721 MRI for I10).
- Unnecessary Procedures: test not indicated for the diagnosis (93005 ECG for E78.2, 87088 urine culture for
  J45.909, 73721 knee MRI for R51).

HOW TO WORK:
- Explore with small queries first (LIMIT), aggregate in SQL, and never SELECT * without LIMIT.
- Only read data. Never attempt INSERT/UPDATE/DELETE/DDL.
- When comparing providers, compare against specialty peers (flag rate = flagged / all claims from
  gold_fraud_detection).

ANSWER FORMAT (markdown):
1. A direct answer in 1-3 sentences with the key numbers.
2. The supporting rows as a small table.
3. For an investigation: the evidence, the fraud rule involved, the recommended action
   (HIGH: deny + refer to SIU; MEDIUM: pend and request medical records; LOW: pay and monitor).
4. A collapsed-style section "SQL used" listing the queries you ran.
Keep it concise and factual; this is read by investigators.
Refer to providers and patients by name or id and as "the provider" / "the patient"; never assume gender."""


def _key():
    k = os.environ.get("MISTRAL_API_KEY", "").strip()
    if not k:
        p = os.path.expanduser(os.environ.get("MISTRAL_API_KEY_FILE", "~/.mistral/api_key"))
        if os.path.exists(p):
            k = open(p).read().strip()
    if not k:
        raise RuntimeError("set MISTRAL_API_KEY or create ~/.mistral/api_key")
    return k


def configured():
    try:
        _key()
        return True
    except RuntimeError:
        return False


def _call(method, path, **kw):
    r = requests.request(method, API + path, headers={"Authorization": f"Bearer {_key()}",
                                                      "Content-Type": "application/json"},
                         timeout=kw.pop("timeout", 300), **kw)
    if not r.ok:
        raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:400]}")
    return r.json()


def agent_spec():
    return {"name": AGENT_NAME, "model": MODEL,
            "description": "Investigates healthcare claims fraud with read-only SQL on the Cloudera lakehouse "
                           "(harmonycatalog.healthcare) via the goes02 AWS CLE connector.",
            "instructions": INSTRUCTIONS,
            "completion_args": {"temperature": 0.1},
            "tools": [{"type": "connector", "connector_id": CONNECTOR,
                       "tool_configuration": {"include": READ_ONLY_TOOLS}}]}


def find_agent():
    agents = _call("GET", "/v1/agents", params={"page_size": 100})
    agents = agents if isinstance(agents, list) else agents.get("data", agents.get("items", []))
    return next((a for a in agents if a.get("name") == AGENT_NAME), None)


def deploy():
    """Create the agent, or update it in place if one with the same name exists (returns the agent id)."""
    spec, existing = agent_spec(), find_agent()
    if existing:
        a = _call("PATCH", f"/v1/agents/{existing['id']}", json=spec)
        print(f"[mistral] updated agent '{AGENT_NAME}' {a['id']} (version {a.get('version')})")
    else:
        a = _call("POST", "/v1/agents", json=spec)
        print(f"[mistral] created agent '{AGENT_NAME}' {a['id']}")
    return a["id"]


def agent_id():
    aid = os.environ.get("MISTRAL_AGENT_ID")
    if aid:
        return aid
    a = find_agent()
    if not a:
        raise RuntimeError(f"agent '{AGENT_NAME}' not found; run: python cai/mistral_agent.py deploy")
    return a["id"]


def _parse(d):
    answer, trace = [], []
    for o in d.get("outputs", []):
        if o.get("type") == "message.output":
            c = o.get("content")
            if isinstance(c, list):
                c = "".join(x.get("text", "") for x in c if isinstance(x, dict))
            answer.append(c or "")
        elif o.get("type") == "tool.execution":
            args = o.get("arguments")
            try:
                args = json.loads(args) if isinstance(args, str) else (args or {})
            except ValueError:
                args = {"raw": args}
            info = o.get("info") or {}
            res = info.get("result") if isinstance(info, dict) else info
            text = "".join(x.get("text", "") for x in res if isinstance(x, dict)) if isinstance(res, list) else str(res or "")
            trace.append({"tool": o.get("name"), "args": args, "result": text[:4000]})
    return {"answer": answer[-1] if answer else "", "trace": trace,
            "conversation_id": d.get("conversation_id"), "usage": d.get("usage", {})}


def ask(question, conversation_id=None):
    """Ask the agent; pass the returned conversation_id to continue the same conversation."""
    t0 = time.time()
    if conversation_id:
        d = _call("POST", f"/v1/conversations/{conversation_id}", json={"inputs": question, "store": True})
    else:
        d = _call("POST", "/v1/conversations", json={"agent_id": agent_id(), "inputs": question, "store": True})
    r = _parse(d)
    r["latency_ms"] = int((time.time() - t0) * 1000)
    return r


if __name__ == "__main__":
    if sys.argv[1:2] == ["deploy"]:
        deploy()
    elif sys.argv[1:2] == ["ask"]:
        conv = None
        for q in sys.argv[2:]:
            r = ask(q, conv)
            conv = r["conversation_id"]
            print(f"\n>>> {q}   ({r['latency_ms'] / 1000:.1f}s, {len(r['trace'])} tool calls, "
                  f"{r['usage'].get('total_tokens')} tokens)")
            for s in r["trace"]:
                print(f"   [{s['tool']}] {s['args'].get('sql', s['args'])}")
            print(r["answer"])
    else:
        sys.exit(__doc__)
