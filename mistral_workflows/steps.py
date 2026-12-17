"""Blocking step implementations for the Mistral workflow (run inside worker activities, never in workflow code).

Uses the repo's CDE API client, the CAI bootstrap (CDE Spark Connect), fraud_data, and the Mistral platform.
"""
import json
import os
import re
import subprocess
import sys
import time

import requests

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for p in ("cai", "dags", "cde_jobs"):
    if os.path.join(REPO, p) not in sys.path:
        sys.path.insert(0, os.path.join(REPO, p))

_spark = None


def _subenv(**extra):
    """Environment for helper subprocesses: include packages installed into the bootstrap scratch dir (CAI jobs)."""
    import bootstrap
    pp = os.pathsep.join(p for p in (bootstrap.PYLIB, os.environ.get("PYTHONPATH", "")) if p)
    return {**os.environ, "PYTHONPATH": pp, **extra}


def spark():
    """Shared Spark Connect session; reconnects if the session was cancelled or expired (e.g. by demo reset)."""
    global _spark
    if _spark is not None:
        try:
            _spark.sql("SELECT 1").collect()
        except Exception:  # noqa: BLE001 - UNIMPLEMENTED / UNAVAILABLE after the CDE session ended
            _spark = None
    if _spark is None:
        import bootstrap
        _spark = bootstrap.get_spark()
    return _spark


def mistral_chat(system, user, json_mode=False, max_tokens=900):
    import mistral_agent
    body = {"model": mistral_agent.MODEL, "temperature": 0.1, "max_tokens": max_tokens,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]}
    if json_mode:
        body["response_format"] = {"type": "json_object"}
    r = requests.post(mistral_agent.API + "/v1/chat/completions", timeout=180, json=body,
                      headers={"Authorization": f"Bearer {mistral_agent._key()}"})
    r.raise_for_status()
    d = r.json()
    return d["choices"][0]["message"]["content"], d.get("usage", {}).get("total_tokens", 0)


# --------------------------------------------------------------------------- 1. ingest
def ingest_new_claims(n):
    """Load n new claims: hc_fraud_pipeline --step incremental over the shared CDE Spark Connect session.

    Runs on the same session as the rest of the workflow instead of a separate CDE batch job: on this shared compute
    a live session and a batch job's pods compete for node capacity and the batch job can sit in STARTING
    indefinitely (verified: cancelling the session unblocked the job within 45 s).
    """
    cmd = [sys.executable, os.path.join(REPO, "cde_jobs", "hc_fraud_pipeline.py"), "--connect", "cai",
           "--step", "incremental", "--n", str(int(n)), "--corrections", "0"]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=1800, env=_subenv())
    log = out.stdout + out.stderr
    m = re.search(r"silver_claims (\d+) -> (\d+)", log)
    if out.returncode != 0 or not m:
        raise RuntimeError("incremental load failed: " + log[-800:])
    before, after = int(m.group(1)), int(m.group(2))
    return {"engine": "CDE Spark Connect session", "first_new_claim_id": f"C{before + 1:05d}",
            "silver_claims": after, "new_claims": after - before}


# --------------------------------------------------------------------------- 2. explain
def explain_new_claims(first_new_claim_id):
    """Mistral hybrid explanations for THIS batch's new claims only (Spark keeps the scores).

    Evidence includes provider-level counts, so new claims change the prompts of many existing claims; analysing only
    the batch keeps the step to a couple of minutes. The scheduled LLM job refreshes the rest."""
    import mistral_agent
    cmd = [sys.executable, os.path.join(REPO, "cde_jobs", "hc_fraud_llm.py"), "--connect", "cai",
           "--mode", "endpoint", "--hybrid", "--model", mistral_agent.MODEL, "--parallelism", "8",
           "--endpoint-url", mistral_agent.API + "/v1/chat/completions", "--api-key-file",
           os.path.expanduser(os.environ.get("MISTRAL_API_KEY_FILE", "~/.mistral/api_key")),
           "--min-claim-id", first_new_claim_id]
    # in the managed container there is no key file: the job reads LLM_API_KEY from the environment instead
    env = _subenv(LLM_API_KEY=mistral_agent._key())
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=3000, env=env)
    log = out.stdout + out.stderr
    m = re.search(r"to process=(\d+)", log)
    errors = re.search(r"llm errors after retries: (\d+)", log)
    if out.returncode != 0 or not m:
        raise RuntimeError("LLM analysis failed: " + log[-800:])
    return {"explained": int(m.group(1)), "errors": int(errors.group(1)) if errors else None}


# --------------------------------------------------------------------------- 3. triage
def triage_new_claims(first_new_claim_id, top_n=3):
    from pyspark.sql import functions as F
    s = spark()
    rows = (s.table("healthcare.gold_fraud_cases").filter(F.col("claim_id") >= first_new_claim_id)
            .join(s.table("healthcare.fraud_llm_analysis").select("claim_id", "risk_level", "risk_score",
                                                                   "recommended_action", "explanation"), "claim_id", "left")
            .orderBy(F.desc_nulls_last("risk_score"), F.desc("amount")).collect())
    cases = [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.asDict().items()} for r in rows]
    if not cases:
        return {"flagged": 0, "cases": [], "note": "No new claims were flagged in this batch."}
    by_level = {}
    for c in cases:
        b = by_level.setdefault(c["risk_level"] or "UNSCORED", {"claims": 0, "amount": 0.0})
        b["claims"] += 1
        b["amount"] += c["amount"] or 0
    prov = {}
    for c in cases:
        prov.setdefault(c["provider_id"], []).append(c)
    top_provider = max(prov, key=lambda p: (sum(1 for c in prov[p] if c["risk_level"] == "HIGH"),
                                            sum(c["amount"] or 0 for c in prov[p])))
    top_claim = sorted(prov[top_provider], key=lambda c: (-(c["risk_score"] or 0), -(c["amount"] or 0)))[0]
    compact = [{k: c[k] for k in ("claim_id", "provider_id", "provider_name", "fraud_type", "amount",
                                  "risk_level", "recommended_action")} for c in cases[:25]]
    import mistral_agent
    r = mistral_agent.ask(
        f"New claims from {first_new_claim_id} onwards were just loaded and scored. Build the pre-payment triage "
        "queue for them. Spark's summary of the newly flagged claims is below; verify it against the lakehouse "
        "with one query and then write the triage note.\n" + json.dumps(
            {"flagged_new_claims": len(cases), "by_risk_level": by_level, "suggested_first_provider": top_provider,
             "cases": compact}, default=str), agent="triage")
    note, tokens = r["answer"], r["usage"].get("total_tokens", 0)
    ranked = sorted(prov, key=lambda p: (-sum(1 for c in prov[p] if c["risk_level"] == "HIGH"),
                                          -sum(c["amount"] or 0 for c in prov[p])))
    top_providers = []
    for p_id in ranked[:max(1, int(top_n))]:
        cl = sorted(prov[p_id], key=lambda c: (-(c["risk_score"] or 0), -(c["amount"] or 0)))
        top_providers.append({"provider_id": p_id, "provider_name": cl[0]["provider_name"], "claim_id": cl[0]["claim_id"],
                              "claim_ids": [c["claim_id"] for c in cl], "new_flagged": len(cl),
                              "high": sum(1 for c in cl if c["risk_level"] == "HIGH"),
                              "amount": round(sum(c["amount"] or 0 for c in cl), 2)})
    return {"top_providers": top_providers, "flagged": len(cases), "by_risk_level": by_level, "amount_held": round(sum(
        v["amount"] for k, v in by_level.items() if k in ("HIGH", "MEDIUM")), 2), "top_provider_id": top_provider,
        "top_claim_id": top_claim["claim_id"], "provider_new_claims": [c["claim_id"] for c in prov[top_provider]],
        "note": note, "tokens": tokens}


# --------------------------------------------------------------------------- 4. investigate
def investigate_provider(provider_id, claim_ids):
    import mistral_agent
    r = mistral_agent.ask(agent="investigator", question=
        f"Investigate provider {provider_id}. Its newest flagged claims are {', '.join(claim_ids[:10])}. "
        "Compare its flag rate and billing with its specialty peers, summarise its fraud pattern across all of its "
        "claims, and say whether it should be referred to the SIU. Keep it under 250 words plus one table.")
    return {"provider_id": provider_id, "answer": r["answer"], "sql": [s["args"].get("sql") for s in r["trace"]
                                                                      if isinstance(s.get("args"), dict)],
            "tool_calls": len(r["trace"]), "tokens": r["usage"].get("total_tokens", 0), "agent": "HC Fraud - Provider Investigator"}


# --------------------------------------------------------------------------- 5. referral
def draft_referral(claim_id, investigation):
    import fraud_data as fd
    s = spark()
    c = fd.claim_detail(s, claim_id)
    p = fd.provider_profile(s, c["provider_id"])
    facts = {"claim": {k: c.get(k) for k in ("claim_id", "patient_id", "provider_id", "provider_name", "specialty",
                                              "claim_date", "diagnosis_code", "procedure_code", "amount",
                                              "fraud_type", "detection_source", "risk_level", "risk_score",
                                              "recommended_action", "explanation")},
             "evidence": c.get("evidence"), "provider": p}
    import mistral_agent
    r = mistral_agent.ask("Write the SIU referral memo for this claim. Facts and the investigator's summary:\n"
                          + json.dumps({"facts": facts, "investigator_summary": investigation[:3000]}, default=str),
                          agent="writer")
    memo, tokens = r["answer"], r["usage"].get("total_tokens", 0)
    return {"claim_id": claim_id, "memo": memo, "facts": json.dumps(facts, default=str), "tokens": tokens}


# --------------------------------------------------------------------------- 6. compliance
def compliance_check(memo, facts_json):
    import mistral_agent
    rr = mistral_agent.ask("Review this SIU referral memo before it is sent. The FACTS are the source of truth; "
                           "query the lakehouse only for statements the facts do not cover, and report material "
                           f"issues only.\n\nFACTS:\n{facts_json}\n\nMEMO:\n{memo}", agent="compliance")
    out, tokens = rr["answer"], rr["usage"].get("total_tokens", 0)
    try:
        r = json.loads(re.search(r"\{.*\}", out, re.S).group(0))
    except Exception:  # noqa: BLE001
        r = {"verdict": "ISSUES", "issues": ["compliance output was not valid JSON"], "checked_items": 0}
    # only material issues count; minor ones are kept for transparency
    raw = r.get("issues") or []
    norm = [i if isinstance(i, dict) else {"severity": "material", "issue": str(i)} for i in raw]
    r["issues"] = [i["issue"] for i in norm if i.get("severity", "material") == "material"]
    r["minor_issues"] = [i["issue"] for i in norm if i.get("severity") == "minor"]
    r["verdict"] = "ISSUES" if r["issues"] else "PASS"
    r["tokens"] = tokens
    r["queries"] = [t["args"].get("sql") for t in rr["trace"] if isinstance(t.get("args"), dict) and t["args"].get("sql")]
    return r


# --------------------------------------------------------------------------- 7. record
RUNS = "healthcare.fraud_workflow_runs"


def record_outcome(run):
    import datetime as dt
    import fraud_data as fd
    from pyspark.sql import types as T
    s = spark()
    decision = "REFERRED_SIU" if run["compliance"].get("verdict") == "PASS" else "NEEDS_INFO"
    note = (f"Mistral workflow: {decision} after compliance {run['compliance'].get('verdict')}. "
            + ("; ".join(run["compliance"].get("issues") or []))[:800])
    review = fd.record_review(s, run["referral"]["claim_id"], decision, note, reviewer="mistral-workflow",
                              source="workflow")
    s.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (run_at timestamp, new_claims int, flagged int, amount_held double,
              provider_id string, claim_id string, decision string, compliance string, triage_note string,
              investigation string, referral_memo string, report_json string)
              USING iceberg TBLPROPERTIES ('format-version'='3')""")
    row = [(dt.datetime.now(dt.timezone.utc).replace(tzinfo=None), int(run["ingest"]["new_claims"]),
            int(run["triage"]["flagged"]), float(run["triage"].get("amount_held") or 0),
            run["triage"].get("top_provider_id"), run["referral"]["claim_id"], decision,
            run["compliance"].get("verdict"), run["triage"]["note"], run["investigation"]["answer"],
            run["referral"]["memo"], json.dumps(run, default=str)[:200000])]
    schema = s.table(RUNS).schema
    s.createDataFrame(row, schema).writeTo(RUNS).append()
    return {"decision": decision, "review_id": review["review_id"], "runs_table": RUNS}


# --------------------------------------------------------------------------- v2: revision loop, recording, brief
def revise_referral(memo, issues, facts_json):
    import mistral_agent
    r = mistral_agent.ask("Revise this SIU referral memo. Fix exactly these compliance issues and return only the "
                          "corrected memo.\n\nISSUES:\n- " + "\n- ".join(issues or ["(none listed)"]) +
                          f"\n\nFACTS:\n{facts_json}\n\nMEMO:\n{memo}", agent="writer")
    return {"memo": r["answer"], "tokens": r["usage"].get("total_tokens", 0)}


def record_cases(cases, decisions, run):
    """Write one investigator decision per case (human decision, or NEEDS_INFO if none arrived) and a run report."""
    import datetime as dt
    import fraud_data as fd
    s = spark()
    written = []
    for c in cases:
        d = decisions.get(c["claim_id"]) or {}
        decision = d.get("decision") or "NEEDS_INFO"
        note = (f"Mistral workflow case {c['provider_id']}: compliance {c['verdict']} after {len(c['history'])} "
                f"check(s); decision {decision} by {d.get('reviewer') or 'workflow (no human decision in time)'}. "
                + (d.get("note") or ""))[:900]
        rv = fd.record_review(s, c["claim_id"], decision, note, reviewer=d.get("reviewer") or "mistral-workflow",
                              source="workflow")
        written.append({"claim_id": c["claim_id"], "decision": decision, "review_id": rv["review_id"]})
    s.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (run_at timestamp, new_claims int, flagged int, amount_held double,
              provider_id string, claim_id string, decision string, compliance string, triage_note string,
              investigation string, referral_memo string, report_json string)
              USING iceberg TBLPROPERTIES ('format-version'='3')""")
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    rows = [(now, int(run["ingest"]["new_claims"]), int(run["triage"]["flagged"]),
             float(run["triage"].get("amount_held") or 0), c["provider_id"], c["claim_id"],
             next(w["decision"] for w in written if w["claim_id"] == c["claim_id"]), c["verdict"],
             run["triage"]["note"], c["investigation"], c["memo"], json.dumps({"case": c, "run": run}, default=str)[:200000])
            for c in cases]
    s.createDataFrame(rows, s.table(RUNS).schema).writeTo(RUNS).append()
    return {"decisions": written, "runs_table": RUNS}


def executive_brief(summary):
    import mistral_agent
    r = mistral_agent.ask("Write the executive brief for this pre-payment fraud workflow run:\n"
                          + json.dumps(summary, default=str)[:20000], agent="briefer")
    return {"brief": r["answer"], "tokens": r["usage"].get("total_tokens", 0)}
