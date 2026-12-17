"""Fraud investigator agent for Cloudera AI.

Tools (all backed by healthcare Iceberg tables via fraud_data):
  get_kpis, find_cases, get_claim, provider_profile, draft_siu_referral, record_decision

Brains:
  * simulated (default)  - deterministic intent planner + templated answers; no LLM needed
  * endpoint             - OpenAI-compatible tool calling, when LLM_ENDPOINT_URL / LLM_MODEL (and LLM_API_KEY) are set

Each answer comes with a trace of the tool calls the agent made, so the UI can show its work.
"""
import json
import os
import re
import urllib.error
import urllib.request

import ask_data
import fraud_data as fd
import mistral_agent

CLAIM_RE = re.compile(r"\bC\d{5}\b", re.I)
PROVIDER_RE = re.compile(r"\bPR\d{3}\b", re.I)
FRAUD_TYPES = {"phantom": "Phantom Billing", "duplicate": "Duplicate Claims", "upcod": "Upcoding",
               "unnecessary": "Unnecessary Procedures"}
DECISION_WORDS = [("false positive", "FALSE_POSITIVE"), ("not fraud", "FALSE_POSITIVE"),
                  ("confirm", "CONFIRMED_FRAUD"), ("refer", "REFERRED_SIU"),
                  ("need info", "NEEDS_INFO"), ("needs info", "NEEDS_INFO"), ("request records", "NEEDS_INFO")]

TOOLS = [
    {"name": "get_kpis", "description": "Overall fraud case KPIs and review progress.", "parameters": {"type": "object", "properties": {}}},
    {"name": "find_cases", "description": "Search flagged claims, highest risk first.",
     "parameters": {"type": "object", "properties": {
         "risk_level": {"type": "string", "enum": ["HIGH", "MEDIUM", "LOW"]},
         "fraud_type": {"type": "string", "enum": list(FRAUD_TYPES.values())},
         "provider_id": {"type": "string"}, "min_amount": {"type": "number"},
         "open_only": {"type": "boolean"}, "limit": {"type": "integer"}}}},
    {"name": "get_claim", "description": "Evidence, LLM analysis and review history for one claim.",
     "parameters": {"type": "object", "properties": {"claim_id": {"type": "string"}}, "required": ["claim_id"]}},
    {"name": "provider_profile", "description": "A provider's claim volume, flag rate versus specialty peers, and fraud mix.",
     "parameters": {"type": "object", "properties": {"provider_id": {"type": "string"}}, "required": ["provider_id"]}},
    {"name": "draft_siu_referral", "description": "Draft a Special Investigations Unit referral memo for a claim.",
     "parameters": {"type": "object", "properties": {"claim_id": {"type": "string"}}, "required": ["claim_id"]}},
    {"name": "ask_data", "description": "Answer an analytical question (counts, totals, rankings, trends by "
     "state/specialty/month...) by generating and running a read-only SQL query.",
     "parameters": {"type": "object", "properties": {"question": {"type": "string"}}, "required": ["question"]}},
    {"name": "record_decision", "description": "Record an investigator decision. Only when the user explicitly asks.",
     "parameters": {"type": "object", "properties": {
         "claim_id": {"type": "string"}, "decision": {"type": "string", "enum": fd.DECISIONS},
         "notes": {"type": "string"}}, "required": ["claim_id", "decision"]}},
]


class FraudAgent:
    def __init__(self, spark, reviewer="agent"):
        self.spark, self.reviewer = spark, reviewer
        self.endpoint, self.model = os.environ.get("LLM_ENDPOINT_URL"), os.environ.get("LLM_MODEL")
        self.key = os.environ.get("LLM_API_KEY", "")
        if not (self.endpoint and self.model) and mistral_agent.configured() and os.environ.get("HC_AGENT_BRAIN") != "simulated":
            # default to the Mistral platform for tool calling when a Mistral key is available
            self.endpoint = mistral_agent.API + "/v1/chat/completions"
            self.model, self.key = mistral_agent.MODEL, mistral_agent._key()
        self.mode = "endpoint" if (self.endpoint and self.model) else "simulated"

    # ------------------------------------------------------------------ tools
    def call_tool(self, name, args):
        s = self.spark
        if name == "get_kpis":
            return fd.kpis(s)
        if name == "find_cases":
            df = fd.case_queue(s, risk_levels=[args["risk_level"]] if args.get("risk_level") else None,
                               fraud_types=[args["fraud_type"]] if args.get("fraud_type") else None,
                               statuses=["OPEN"] if args.get("open_only") else None,
                               provider_id=args.get("provider_id"), min_amount=args.get("min_amount"),
                               limit=int(args.get("limit") or 5))
            return json.loads(df.to_json(orient="records", date_format="iso"))
        if name == "get_claim":
            return fd.claim_detail(s, args["claim_id"])
        if name == "provider_profile":
            return fd.provider_profile(s, args["provider_id"])
        if name == "draft_siu_referral":
            return {"memo": self._referral_memo(fd.claim_detail(s, args["claim_id"]))}
        if name == "ask_data":
            r = ask_data.ask(s, args["question"], max_rows=50)
            rows = json.loads(r["df"].to_json(orient="records", date_format="iso")) if r["df"] is not None else []
            return {"sql": r["sql"], "rows": rows, "error": r["error"], "attempts": r["attempts"],
                    "latency_ms": r["latency_ms"]}
        if name == "record_decision":
            return fd.record_review(s, args["claim_id"], args["decision"], args.get("notes", ""),
                                    reviewer=self.reviewer, source="agent")
        raise ValueError(f"unknown tool {name}")

    def _referral_memo(self, c):
        if not c.get("is_flagged"):
            return f"Claim {c['claim_id']} is not a flagged fraud case; no referral drafted."
        e = c.get("evidence", {})
        lines = [f"### SIU referral: claim {c['claim_id']}",
                 f"**Provider:** {c.get('provider_name')} ({c.get('provider_id')}), {c.get('specialty')}  ",
                 f"**Patient:** {c.get('patient_id')}  **Service date:** {c.get('claim_date')}  "
                 f"**Billed:** ${c.get('amount', 0):,.2f}",
                 f"**Suspected scheme:** {c.get('fraud_type')} (detected by {c.get('detection_source')})  ",
                 f"**Risk:** {c.get('risk_level')} ({c.get('risk_score')}), model confidence {c.get('confidence')}",
                 "", "**Basis for referral**", f"{c.get('explanation')}", "", "**Evidence**",
                 f"- Diagnosis {e.get('diagnosis_code')} / procedure {e.get('procedure_code')}"
                 + (f"; rule: {e['rule_rationale']}" if e.get("rule_rationale") else "")]
        if e.get("days_after_death"):
            lines.append(f"- Service {e['days_after_death']} days after recorded date of death ({e.get('date_of_death')})")
        if (e.get("identical_copies") or 1) > 1:
            lines.append(f"- {e['identical_copies']} identical submissions")
        if e.get("amount_vs_peer"):
            lines.append(f"- Billed {e['amount_vs_peer']}x the peer average (${e.get('peer_avg_amount', 0):,.0f})")
        lines.append(f"- Provider has {e.get('provider_flagged_claims')} flagged of {e.get('provider_total_claims')} claims")
        lines += ["", f"**Recommended action:** {c.get('recommended_action')}",
                  "**Requested:** medical records, proof of service, and remittance history for this provider."]
        return "\n".join(lines)

    # ------------------------------------------------------------------ simulated brain
    def _plan(self, text):
        t = text.lower()
        claims = [c.upper() for c in CLAIM_RE.findall(text)]
        provs = [p.upper() for p in PROVIDER_RE.findall(text)]
        ftype = next((v for k, v in FRAUD_TYPES.items() if k in t), None)
        risk = next((r for r in ("HIGH", "MEDIUM", "LOW") if r.lower() in t), None)
        decision = next((d for w, d in DECISION_WORDS if w in t), None)
        if claims and decision and any(w in t for w in ("mark", "record", "set", "flag as", "decide")):
            return [("record_decision", {"claim_id": claims[0], "decision": decision, "notes": text[:500]})]
        if claims and any(w in t for w in ("referral", "memo", "siu", "refer")):
            return [("draft_siu_referral", {"claim_id": claims[0]})]
        if claims:
            return [("get_claim", {"claim_id": c}) for c in claims[:3]]
        if provs:
            return [("provider_profile", {"provider_id": provs[0]}),
                    ("find_cases", {"provider_id": provs[0], "limit": 5})]
        analytical = re.search(r"\b(per|by|each|share|percent|average|avg|trend|month|year|state|specialt\w*|"
                               r"insurance|compare|distribution|rank|top \d+)\b", t)
        if ask_data.configured() and (t.startswith(("sql:", "ask:", "query:")) or analytical):
            return [("ask_data", {"question": re.sub(r"^(sql|ask|query):\s*", "", text, flags=re.I)})]
        if any(w in t for w in ("kpi", "summary", "overview", "how many", "total", "progress", "status")):
            return [("get_kpis", {})]
        if any(w in t for w in ("case", "claim", "show", "list", "top", "riskiest", "worst", "open", "queue")) or ftype or risk:
            return [("find_cases", {"risk_level": risk, "fraud_type": ftype, "limit": 5,
                                    "open_only": "open" in t or "unreviewed" in t})]
        if ask_data.configured():
            return [("ask_data", {"question": text})]
        return []

    def _compose(self, text, trace):
        if not trace:
            return ("I can answer analytical questions with SQL (*flagged amount per state*), summarise fraud KPIs, find cases (e.g. *top high-risk upcoding cases*), explain a claim "
                    "(*explain C05977*), profile a provider (*profile PR136*), draft an SIU referral "
                    "(*draft a referral for C05977*), or record a decision (*mark C05977 as confirmed fraud*).")
        out = []
        for step in trace:
            name, r = step["tool"], step["result"]
            if "error" in step:
                out.append(f"`{name}` failed: {step['error']}")
            elif name == "get_kpis":
                out.append(f"There are **{r['cases']:,} flagged cases** worth **${r['amount']:,.0f}** "
                           f"(average ${r['avg_amount']:,.0f}); **{r['high_risk']:,}** are high risk. "
                           f"Investigators have reviewed {r['reviewed']:,} ({r['confirmed']} confirmed, "
                           f"{r['referred']} referred to SIU, {r['false_positive']} false positives); "
                           f"**{r['open']:,} remain open**.")
            elif name == "find_cases":
                if not r:
                    out.append("No cases match that request.")
                else:
                    rows = "\n".join(f"| {c['claim_id']} | {c['risk_level']} {c['risk_score']} | {c['fraud_type']} | "
                                     f"${c['amount']:,.0f} | {c['provider_name']} ({c['provider_id']}) | {c['review_status']} |"
                                     for c in r)
                    out.append("| Claim | Risk | Type | Amount | Provider | Review |\n|---|---|---|---|---|---|\n" + rows)
            elif name == "get_claim":
                if not r.get("found"):
                    out.append(f"I couldn't find claim {r['claim_id']}.")
                elif not r.get("is_flagged"):
                    out.append(f"Claim {r['claim_id']} is in the data but was **not flagged** by any fraud rule or label.")
                else:
                    hist = r["review_history"]
                    out.append(f"**{r['claim_id']}** is **{r['risk_level']} risk ({r['risk_score']})**, "
                               f"{r['fraud_type']} via {r['detection_source']}, ${r['amount']:,.2f}, "
                               f"{r['provider_name']} ({r['specialty']}).\n\n{r['explanation']}\n\n"
                               f"Recommended: *{r['recommended_action']}*. Review status: **{r['review_status']}**"
                               + (f" (last by {hist[0]['reviewer']})." if hist else "."))
            elif name == "provider_profile":
                if not r.get("found"):
                    out.append(f"Provider {r['provider_id']} not found.")
                else:
                    mix = ", ".join(f"{k} {v}" for k, v in sorted(r["flagged_by_type"].items(), key=lambda x: -x[1]))
                    ratio = r["flag_rate"] / r["specialty_avg_flag_rate"] if r["specialty_avg_flag_rate"] else 0
                    out.append(f"**{r['provider_name']} ({r['provider_id']})**, {r['specialty']}, {r['provider_state']}: "
                               f"{r['flagged']} of {r['claims']} claims flagged (**{r['flag_rate']:.0%}** vs "
                               f"{r['specialty_avg_flag_rate']:.0%} for {r['specialty']}, {ratio:.1f}x), "
                               f"${r['flagged_amount']:,.0f} flagged of ${r['billed']:,.0f} billed. Mix: {mix}.")
            elif name == "draft_siu_referral":
                out.append(r["memo"])
            elif name == "ask_data":
                if r.get("error"):
                    out.append(f"I couldn't answer that with SQL ({r['error']}).\n\n```sql\n{r.get('sql') or ''}\n```")
                else:
                    rows = r["rows"][:15]
                    table = ""
                    if rows:
                        cols = list(rows[0])
                        table = ("| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n" + "\n".join(
                            "| " + " | ".join(f"{v:,.2f}" if isinstance(v, float) else str(v) for v in x.values())
                            + " |" for x in rows))
                    more = f"\n\n_{len(r['rows'])} rows; showing 15._" if len(r["rows"]) > 15 else ""
                    out.append(f"```sql\n{r['sql']}\n```\n\n{table or 'No rows.'}{more}")
            elif name == "record_decision":
                out.append(f"Recorded **{r['decision']}** for {r['claim_id']} (review {r['review_id'][:8]}).")
        return "\n\n".join(out)

    # ------------------------------------------------------------------ endpoint brain
    def _chat(self, messages):
        body = json.dumps({"model": self.model, "messages": messages, "temperature": 0,
                           "tools": [{"type": "function", "function": t} for t in TOOLS]}).encode()
        key = self.key
        req = urllib.request.Request(self.endpoint, data=body, method="POST", headers={
            "Content-Type": "application/json", **({"Authorization": f"Bearer {key}"} if key else {})})
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read())["choices"][0]["message"]
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"LLM endpoint {e.code}: {e.read().decode(errors='replace')[:600]}") from None

    def _ask_endpoint(self, text, history):
        msgs = [{"role": "system", "content": "You are a healthcare payment-integrity investigator assistant. Use the "
                 "tools to answer from data; never invent claim facts or numbers. For counts, totals, rankings or "
                 "trends use ask_data. Only call record_decision when the user explicitly asks to record a decision. "
                 "Answer in concise markdown with the key numbers first; refer to people as the provider / the patient."}]
        msgs += history[-8:] + [{"role": "user", "content": text}]
        trace = []
        for _ in range(6):
            m = self._chat(msgs)
            calls = m.get("tool_calls") or []
            if not calls:
                return m.get("content") or "", trace
            # echo the assistant turn back with standard fields only (Mistral rejects extras such as "index")
            msgs.append({"role": "assistant", "content": m.get("content") or "",
                         "tool_calls": [{"id": c["id"], "type": "function",
                                         "function": {"name": c["function"]["name"],
                                                      "arguments": c["function"].get("arguments") or "{}"}}
                                        for c in calls]})
            for c in calls:
                args = json.loads(c["function"].get("arguments") or "{}")
                step = {"tool": c["function"]["name"], "args": args}
                try:
                    step["result"] = self.call_tool(step["tool"], args)
                except Exception as e:  # noqa: BLE001
                    step["result"], step["error"] = None, str(e)
                trace.append(step)
                msgs.append({"role": "tool", "tool_call_id": c["id"], "name": step["tool"],
                             "content": json.dumps(step["result"], default=str)[:6000]})
        return "I stopped after 6 tool rounds.", trace

    # ------------------------------------------------------------------ entry point
    def ask(self, text, history=None):
        if self.mode == "endpoint":
            answer, trace = self._ask_endpoint(text, history or [])
            return {"answer": answer, "trace": trace, "mode": self.mode}
        trace = []
        for name, args in self._plan(text):
            args = {k: v for k, v in args.items() if v not in (None, False)}
            step = {"tool": name, "args": args}
            try:
                step["result"] = self.call_tool(name, args)
            except Exception as e:  # noqa: BLE001
                step["result"], step["error"] = None, str(e)
            trace.append(step)
        return {"answer": self._compose(text, trace), "trace": trace, "mode": self.mode}


if __name__ == "__main__":
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import bootstrap
    agent = FraudAgent(bootstrap.get_spark(), reviewer="cli")
    for q in sys.argv[1:] or ["give me a summary", "top high risk upcoding cases", "explain C05977",
                              "profile PR136", "draft an SIU referral for C05977"]:
        r = agent.ask(q)
        print(f"\n>>> {q}\n   tools: {[(s['tool'], s['args']) for s in r['trace']]}\n{r['answer']}")
