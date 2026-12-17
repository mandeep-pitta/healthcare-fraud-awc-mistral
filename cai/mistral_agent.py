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
    k = (os.environ.get("MISTRAL_HC_API_KEY") or os.environ.get("MISTRAL_API_KEY") or "").strip()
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


CONNECTOR_TOOL = {"type": "connector", "connector_id": CONNECTOR, "tool_configuration": {"include": READ_ONLY_TOOLS}}
METRICS = """METRICS CONTRACT - every agent uses exactly these definitions (they are how Spark computed the facts):
- peer_avg_amount = average billed amount of NON-flagged claims with the same procedure_code, all providers
  (= evidence.peer_avg_amount). SQL: SELECT avg(amount) FROM harmonycatalog.healthcare.gold_fraud_detection
  WHERE procedure_code = '<code>' AND is_flagged = false
- amount_vs_peer = claim amount / peer_avg_amount (= evidence.amount_vs_peer).
- provider flag rate = provider's flagged claims / provider's total claims in gold_fraud_detection
  (= provider.flag_rate; also evidence.provider_flagged_claims / evidence.provider_total_claims).
- specialty average flag rate = SIMPLE AVERAGE of the per-provider flag rates of all providers in the specialty,
  including this provider (= provider.specialty_avg_flag_rate). SQL: SELECT avg(rate) FROM (SELECT provider_id,
  avg(CASE WHEN is_flagged THEN 1.0 ELSE 0 END) AS rate FROM harmonycatalog.healthcare.gold_fraud_detection
  WHERE specialty = '<specialty>' GROUP BY provider_id)
- flagged share = provider.flagged_amount / provider.billed.
When a number is present in the facts, the facts are the source of truth: quote it, do not recompute it another way.
Rounding: percentages to 1 decimal place, money to whole dollars; differences within 1 percentage point or 1% are
not errors.
"""
COMMON = INSTRUCTIONS[INSTRUCTIONS.index("DATA -"):INSTRUCTIONS.index("ANSWER FORMAT")] + METRICS
STYLE = ('Refer to providers and patients by name or id and as "the provider" / "the patient"; never assume gender. '
         "Never invent numbers, claim ids or names.")

# The SIU desk: four specialised agents, chained with handoffs (triage -> investigator -> writer -> compliance).
TEAM = {
    "triage": {
        "name": "HC Fraud - Triage Lead",
        "description": "Pre-payment triage: decides which newly flagged claims to deny/refer, pend or pay, and which "
                       "provider to investigate first.",
        "tools": [CONNECTOR_TOOL], "handoffs": ["investigator"],
        "instructions": "You are the pre-payment review lead at a health plan. Before claims are paid you build the "
                        "triage queue from the data you query.\n" + COMMON +
                        "OUTPUT (markdown, max 200 words): counts and dollars to DENY+REFER (HIGH), PEND for records "
                        "(MEDIUM) and PAY+monitor (LOW); dominant schemes; the provider to investigate first and why. "
                        "If the user wants the provider investigated, hand off to the Provider Investigator. " + STYLE},
    "investigator": {
        "name": "HC Fraud - Provider Investigator",
        "description": "Builds the case on one provider: flag rate versus specialty peers, billing pattern over time, "
                       "fraud mix, patients involved.",
        "tools": [CONNECTOR_TOOL], "handoffs": ["writer"],
        "instructions": "You are an SIU investigator building a case on one provider.\n" + COMMON +
                        "OUTPUT (markdown, max 300 words + one table): flag rate vs specialty peers, flagged dollars, "
                        "fraud mix, notable claims, and a clear refer / do-not-refer recommendation. If asked to write "
                        "the referral, hand off to the SIU Referral Writer. " + STYLE},
    "writer": {
        "name": "HC Fraud - SIU Referral Writer",
        "description": "Writes the formal Special Investigations Unit referral memo from verified facts.",
        "tools": [], "handoffs": ["compliance"],
        "instructions": "You write Special Investigations Unit (SIU) referral memos for a health plan, using ONLY the "
                        "facts provided in the conversation (claim, evidence, provider profile, investigation). Take "
                        "every number from the FACTS exactly (rounded per the metrics contract); never take a number from "
                        "the investigator summary or a reviewer comment unless it matches the facts.\n" + METRICS + 
                        "Memo (markdown, max 300 words): header (claim, provider, patient, service date, billed "
                        "amount), suspected scheme, basis for referral citing the evidence numbers, provider pattern "
                        "versus specialty peers, documents requested, recommended action. When you are given a memo and "
                        "a list of compliance issues, return the corrected memo only, fixing exactly those issues and "
                        "changing nothing that was correct. When the memo is done and the user wants it reviewed, hand "
                        "off to the Compliance Reviewer. " + STYLE},
    "compliance": {
        "name": "HC Fraud - Compliance Reviewer",
        "description": "Verifies every number, date and code in a referral memo against the lakehouse before it is sent.",
        "tools": [CONNECTOR_TOOL], "handoffs": [],
        "instructions": "You are a compliance reviewer for SIU referral memos. Check every factual statement in the "
                        "memo (claim id, patient, provider, dates, codes, amounts, counts, rates). The FACTS provided "
                        "are the source of truth: a statement that matches the facts (within the rounding tolerance) "
                        "is correct - do NOT recompute it with a different definition. Query the lakehouse only for "
                        "statements that are not covered by the facts, using the metrics contract definitions.\n" +
                        COMMON +
                        "Report only MATERIAL issues: a wrong id, date, code, amount or count; a rate outside the "
                        "tolerance; a statement not supported by the facts or the data; a conclusion that contradicts "
                        "the evidence. NOT issues (never report): 19.23% vs 19.2%; 15.03% vs 15%; $1,451 vs $1,451.00; "
                        "'about 2.4x' vs 2.42; different wording of a correct fact. "
                        'Respond with JSON only: {"verdict": "PASS" or "ISSUES", "issues": [{"severity": "material" or '
                        '"minor", "issue": string}], "checked_items": integer, "queries_run": integer}. '
                        "verdict is ISSUES only if at least one issue is material."},
}
TEAM["briefer"] = {
    "name": "HC Fraud - Executive Briefer",
    "description": "Turns a workflow run's results into a one-page executive brief for payment-integrity leadership.",
    "tools": [], "handoffs": [],
    "instructions": "You write one-page executive briefs (markdown, max 220 words) for health-plan payment-integrity "
                    "leadership, using ONLY the run results provided. Structure: 1) headline: dollars held back before "
                    "payment and number of SIU referrals; 2) pre-payment queue: claims and dollars per risk level "
                    "(these are payment holds, NOT referrals); 3) SIU referrals: one line per case (provider, claim, "
                    "compliance verdict and review rounds, human decision and who made it); 4) 2-3 recommended next "
                    "actions. Never call queue claims 'referred'. Investigations in the results are finished: do not "
                    "list them as pending. Only list something as pending if the results say it is. " + STYLE}
TEAM["investigator_general"] = {"name": AGENT_NAME, "tools": [CONNECTOR_TOOL], "handoffs": [],
                                "description": "Investigates healthcare claims fraud with read-only SQL on the Cloudera "
                                               "lakehouse (harmonycatalog.healthcare) via the goes02 AWS CLE connector.",
                                "instructions": INSTRUCTIONS}


def _list_agents():
    agents = _call("GET", "/v1/agents", params={"page_size": 100})
    return agents if isinstance(agents, list) else agents.get("data", agents.get("items", []))


def find_agent(name=AGENT_NAME):
    return next((a for a in _list_agents() if a.get("name") == name), None)


def _upsert(spec):
    existing = find_agent(spec["name"])
    if existing:
        a = _call("PATCH", f"/v1/agents/{existing['id']}", json=spec)
        print(f"[mistral] updated agent '{spec['name']}' {a['id']} (version {a.get('version')})")
    else:
        a = _call("POST", "/v1/agents", json=spec)
        print(f"[mistral] created agent '{spec['name']}' {a['id']}")
    return a["id"]


def deploy():
    """Create/update the general investigator and the four-agent SIU desk, then wire the handoffs."""
    ids = {}
    for key, t in TEAM.items():
        ids[key] = _upsert({"name": t["name"], "model": MODEL, "description": t["description"],
                            "instructions": t["instructions"], "completion_args": {"temperature": 0.1},
                            "tools": t["tools"]})
    for key, t in TEAM.items():
        if t["handoffs"]:
            _call("PATCH", f"/v1/agents/{ids[key]}", json={"handoffs": [ids[h] for h in t["handoffs"]]})
            print(f"[mistral] handoffs {t['name']} -> {[TEAM[h]['name'] for h in t['handoffs']]}")
    return ids


def agent_id(name=None):
    if not name and os.environ.get("MISTRAL_AGENT_ID"):
        return os.environ["MISTRAL_AGENT_ID"]
    name = TEAM[name]["name"] if name in TEAM else (name or AGENT_NAME)
    a = find_agent(name)
    if not a:
        raise RuntimeError(f"agent '{name}' not found; run: python cai/mistral_agent.py deploy")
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


def ask(question, conversation_id=None, agent=None):
    """Ask an agent (TEAM key such as 'triage', or an agent name; default the general investigator).
    Pass the returned conversation_id to continue the same conversation."""
    t0 = time.time()
    if conversation_id:
        d = _call("POST", f"/v1/conversations/{conversation_id}", json={"inputs": question, "store": True})
    else:
        d = _call("POST", "/v1/conversations", json={"agent_id": agent_id(agent), "inputs": question, "store": True})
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
