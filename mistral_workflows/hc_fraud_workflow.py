"""Mistral Workflows: healthcare fraud SIU command center (v2).

Parent  hc-fraud-prepayment-investigation
  ingest (CDE) → score + explain (Spark + Mistral) → triage (Triage Lead)
  → fan-out: one child workflow per top provider, in parallel
  → human approval gate (signal `review`, timeout → NEEDS_INFO) → record (Iceberg) → executive brief (Briefer)
  live progress: query `state`

Child   hc-fraud-provider-case
  investigate (Provider Investigator) → draft (SIU Referral Writer)
  → compliance check (Compliance Reviewer) ⟲ revise (Writer), at most `max_revisions` times

Workflow code is deterministic and only orchestrates; all I/O happens in activities (mistral_workflows.steps).
"""
import asyncio
import datetime as dt

from pydantic import BaseModel

from mistralai.workflows import activity, workflow

MIN = dt.timedelta(minutes=1)
DECISIONS = ("REFERRED_SIU", "CONFIRMED_FRAUD", "NEEDS_INFO", "FALSE_POSITIVE")


def _steps():
    from mistral_workflows import steps   # lazy: the workflow sandbox never imports pyspark / requests
    return steps


# --------------------------------------------------------------------------- activities
@activity(name="ingest_new_claims", start_to_close_timeout=30 * MIN, retry_policy_max_attempts=1)
async def ingest_new_claims(n: int) -> dict:
    return await asyncio.to_thread(_steps().ingest_new_claims, n)


@activity(name="explain_new_claims", start_to_close_timeout=60 * MIN, retry_policy_max_attempts=2)
async def explain_new_claims(first_new_claim_id: str) -> dict:
    return await asyncio.to_thread(_steps().explain_new_claims, first_new_claim_id)


@activity(name="triage_new_claims", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=3)
async def triage_new_claims(first_new_claim_id: str, top_n: int) -> dict:
    return await asyncio.to_thread(_steps().triage_new_claims, first_new_claim_id, top_n)


@activity(name="investigate_provider", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=3)
async def investigate_provider(provider_id: str, claim_ids: list[str]) -> dict:
    return await asyncio.to_thread(_steps().investigate_provider, provider_id, claim_ids)


@activity(name="draft_referral", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=3)
async def draft_referral(claim_id: str, investigation: str) -> dict:
    return await asyncio.to_thread(_steps().draft_referral, claim_id, investigation)


@activity(name="compliance_check", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=3)
async def compliance_check(memo: str, facts_json: str) -> dict:
    return await asyncio.to_thread(_steps().compliance_check, memo, facts_json)


@activity(name="revise_referral", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=3)
async def revise_referral(memo: str, issues: list[str], facts_json: str) -> dict:
    return await asyncio.to_thread(_steps().revise_referral, memo, issues, facts_json)


@activity(name="record_cases", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=2)
async def record_cases(cases: list[dict], decisions: dict, run: dict) -> dict:
    return await asyncio.to_thread(_steps().record_cases, cases, decisions, run)


@activity(name="executive_brief", start_to_close_timeout=10 * MIN, retry_policy_max_attempts=3)
async def executive_brief(summary: dict) -> dict:
    return await asyncio.to_thread(_steps().executive_brief, summary)


# --------------------------------------------------------------------------- child: one provider case
class CaseParams(BaseModel):
    provider_id: str
    provider_name: str = ""
    claim_id: str
    claim_ids: list[str]
    max_revisions: int = 2


@workflow.define(name="hc-fraud-provider-case", execution_timeout=dt.timedelta(hours=1))
class ProviderCase:
    @workflow.entrypoint
    async def run(self, params: CaseParams) -> dict:
        inv = await investigate_provider(params.provider_id, params.claim_ids)
        ref = await draft_referral(params.claim_id, inv["answer"])
        memo, history = ref["memo"], []
        for attempt in range(params.max_revisions + 1):          # self-correcting review loop
            chk = await compliance_check(memo, ref["facts"])
            history.append({"version": attempt + 1, "verdict": chk.get("verdict"), "issues": chk.get("issues") or [],
                            "queries": len(chk.get("queries") or [])})
            if chk.get("verdict") == "PASS" or attempt == params.max_revisions:
                break
            memo = (await revise_referral(memo, chk.get("issues") or [], ref["facts"]))["memo"]
        return {"provider_id": params.provider_id, "provider_name": params.provider_name, "claim_id": params.claim_id,
                "investigation": inv["answer"], "investigation_sql": inv.get("sql", []), "memo": memo,
                "verdict": history[-1]["verdict"], "history": history}


# --------------------------------------------------------------------------- parent: SIU command center
@workflow.define(name="hc-fraud-prepayment-investigation", execution_timeout=dt.timedelta(hours=3))
class FraudPrepaymentInvestigation:
    def __init__(self) -> None:
        self.state = {"phase": "starting", "cases": {}, "decisions": {}, "awaiting": [], "brief": None}

    @workflow.query(name="state")
    def get_state(self) -> dict:
        return self.state

    @workflow.signal(name="review")
    async def review(self, claim_id: str, decision: str, note: str = "", reviewer: str = "investigator") -> None:
        if decision in DECISIONS and claim_id in self.state["awaiting"]:
            self.state["decisions"][claim_id] = {"decision": decision, "note": note, "reviewer": reviewer}

    def _phase(self, name):
        self.state["phase"] = name

    async def _case(self, p: dict, max_revisions: int) -> dict:
        self.state["cases"][p["provider_id"]] = {**p, "status": "investigating"}
        r = await workflow.execute_workflow(ProviderCase, CaseParams(
            provider_id=p["provider_id"], provider_name=p.get("provider_name", ""), claim_id=p["claim_id"],
            claim_ids=p["claim_ids"], max_revisions=max_revisions), execution_timeout=dt.timedelta(hours=1))
        self.state["cases"][p["provider_id"]] = {**p, "status": "ready for approval", "verdict": r["verdict"],
                                                 "versions": len(r["history"]), "history": r["history"],
                                                 "memo": r["memo"], "investigation": r["investigation"]}
        return r

    @workflow.entrypoint
    async def run(self, new_claims: int = 200, investigate_top: int = 3, max_revisions: int = 2,
                  approval_timeout_minutes: int = 30) -> dict:
        self._phase("ingesting new claims (CDE)")
        ingest = await ingest_new_claims(new_claims)
        self.state["ingest"] = ingest

        self._phase("scoring + explaining new claims (Spark + Mistral)")
        explain = await explain_new_claims(ingest["first_new_claim_id"])
        self.state["explain"] = explain

        self._phase("pre-payment triage (Triage Lead)")
        triage = await triage_new_claims(ingest["first_new_claim_id"], investigate_top)
        self.state["triage"] = {k: triage.get(k) for k in ("flagged", "by_risk_level", "amount_held", "note",
                                                           "top_providers")}
        if not triage["flagged"]:
            self._phase("done: nothing flagged")
            return {"status": "nothing flagged", "ingest": ingest}

        self._phase(f"investigating {len(triage['top_providers'])} providers in parallel")
        cases = await asyncio.gather(*(self._case(p, max_revisions) for p in triage["top_providers"]))

        self.state["awaiting"] = [c["claim_id"] for c in cases]
        self._phase("awaiting SIU approval")
        try:
            await workflow.wait_condition(lambda: all(c in self.state["decisions"] for c in self.state["awaiting"]),
                                          timeout=dt.timedelta(minutes=approval_timeout_minutes),
                                          timeout_summary="siu-approval")
        except asyncio.TimeoutError:
            self.state["approval_timed_out"] = True

        self._phase("recording decisions (Iceberg)")
        run = {"ingest": ingest, "explain": explain, "triage": self.state["triage"]}
        recorded = await record_cases(list(cases), self.state["decisions"], run)

        self._phase("writing executive brief (Executive Briefer)")
        decided = {d["claim_id"]: d["decision"] for d in recorded["decisions"]}
        summary = {
            "run": {"new_claims": ingest["new_claims"], "flagged_new_claims": triage["flagged"],
                    "status": "all steps completed; investigations finished; decisions recorded"},
            "pre_payment_queue": {"note": "Payment holds from triage. These are queue actions, NOT SIU referrals.",
                                  "amount_held_usd": triage["amount_held"], "by_risk_level": triage["by_risk_level"]},
            "siu_referrals": [{"provider_id": c["provider_id"], "provider_name": c["provider_name"],
                               "claim_id": c["claim_id"], "compliance_verdict": c["verdict"],
                               "review_rounds": len(c["history"]), "human_decision": decided.get(c["claim_id"]),
                               "decided_by": (self.state["decisions"].get(c["claim_id"]) or {}).get("reviewer",
                                                                                                    "timeout default")}
                              for c in cases],
            "approval_timed_out": bool(self.state.get("approval_timed_out"))}
        brief = await executive_brief(summary)
        self.state["brief"] = brief["brief"]
        self._phase("completed")
        return {"status": "completed", "new_claims": ingest["new_claims"], "flagged": triage["flagged"],
                "amount_held": triage["amount_held"], "brief": brief["brief"],
                "cases": [{"provider": r["provider_id"], "claim": r["claim_id"], "compliance": r["compliance_verdict"],
                           "review_rounds": r["review_rounds"], "decision": r["human_decision"]}
                          for r in summary["siu_referrals"]], "summary": summary}
