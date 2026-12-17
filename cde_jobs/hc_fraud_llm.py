#!/usr/bin/env python3
"""
Healthcare fraud: LLM analysis of flagged claims as a CDE Spark job (Spark 4.x + Iceberg v3).

Reads   healthcare.gold_fraud_detection (+ silver_patients, ref_dx_proc_rules)
Writes  healthcare.fraud_llm_analysis   (one row per flagged claim, MERGEd; unchanged prompts are skipped)

Pipeline per claim:
  1. evidence  - Spark computes the facts an investigator would cite (days after death, duplicate copies,
                 peer amount ratio, provider history, rule rationale)
  2. prompt    - a versioned system + user prompt is built from that evidence; its hash decides re-processing
  3. "LLM"     - a Python UDF runs on the executors, one call per claim, parallelism = --parallelism
                 --mode mock      deterministic simulated model (no network; tokens, latency, failures simulated)
                 --mode endpoint  real OpenAI-compatible /chat/completions endpoint (e.g. Cloudera AI Inference)
  4. output    - structured JSON parsed into columns: risk_score, risk_level, recommended_action, confidence,
                 explanation, plus status / attempts / tokens / latency for observability

CDE job args (mock):      --mode mock
CDE job args (endpoint):  --mode endpoint --endpoint-url https://<host>/v1/chat/completions --model <model-id>
                          and job conf  spark.executorEnv.LLM_API_KEY=<token>   (never put keys in args/code)
Over Spark Connect:       python hc_fraud_llm.py --mode mock --connect mpitta-spark-session
As a Cloudera AI job:     script cde_jobs/hc_fraud_llm.py, arguments  --mode mock --connect cai
"""
import argparse
import os
import time

from pyspark.sql import SparkSession, Window as W, functions as F, types as T

DB = "healthcare"
TARGET = f"{DB}.fraud_llm_analysis"
PROMPT_VERSION = "fraud-explainer-v1"

SYSTEM_PROMPT = (
    "You are a healthcare payment-integrity analyst. Given one flagged medical claim and its evidence, "
    "explain in 2-3 plain sentences why it is suspicious, citing only the evidence provided. "
    "Respond with JSON only: {\"risk_level\": \"HIGH|MEDIUM|LOW\", \"risk_score\": 0-1, "
    "\"recommended_action\": string, \"confidence\": 0-1, \"explanation\": string}."
)

HYBRID_PROMPT = (
    "You are a healthcare payment-integrity analyst. Given one flagged medical claim and its evidence, write "
    "2-3 plain sentences for an investigator explaining why it is suspicious. Cite the specific evidence: days "
    "after the date of death, identical submissions, billed amount versus the peer average, the coding rule "
    "rationale, and the provider's flagged-claim history, whichever are present. Do not invent facts, do not "
    "give a risk score, and refer to people as the patient or the provider. "
    "Respond with JSON only: {\"explanation\": string}."
)

LLM_RESULT = T.StructType([
    T.StructField("risk_score", T.DoubleType()),
    T.StructField("risk_level", T.StringType()),
    T.StructField("recommended_action", T.StringType()),
    T.StructField("confidence", T.DoubleType()),
    T.StructField("explanation", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("attempts", T.IntegerType()),
    T.StructField("prompt_tokens", T.IntegerType()),
    T.StructField("completion_tokens", T.IntegerType()),
    T.StructField("latency_ms", T.IntegerType()),
    T.StructField("error", T.StringType()),
])


# --------------------------------------------------------------------------- spark
def get_spark(connect_session=None):
    if connect_session == "cai":          # Cloudera AI: bootstrap installs the client and ensures a CDE session
        import os, sys
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cai"))
        import bootstrap
        spark = bootstrap.get_spark()
    elif connect_session:
        from cde import CDESparkConnectSession
        spark = CDESparkConnectSession.builder.sessionName(connect_session).get()
    else:
        spark = SparkSession.builder.appName("hc-fraud-llm").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    return spark


# --------------------------------------------------------------------------- 1. evidence
def build_evidence(spark):
    g = spark.table(f"{DB}.gold_fraud_detection")
    pats = spark.table(f"{DB}.silver_patients").select("patient_id", "date_of_death")
    rules = spark.table(f"{DB}.ref_dx_proc_rules").select("diagnosis_code", "procedure_code", "rationale")

    # peer benchmark: average legitimate billed amount for the same procedure
    peer = (g.filter(~F.col("is_flagged")).groupBy("procedure_code")
             .agg(F.round(F.avg("amount"), 2).alias("peer_avg_amount")))
    sig = ["patient_id", "provider_id", "claim_date", "diagnosis_code", "procedure_code", "amount"]
    prov = W.partitionBy("provider_id")

    return (g.withColumn("identical_copies", F.count("*").over(W.partitionBy(*sig)))
             .withColumn("provider_flagged_claims", F.sum(F.col("is_flagged").cast("int")).over(prov))
             .withColumn("provider_total_claims", F.count("*").over(prov))
             .filter("is_flagged")
             .join(pats, "patient_id", "left")
             .join(rules, ["diagnosis_code", "procedure_code"], "left")
             .join(peer, "procedure_code", "left")
             .withColumn("days_after_death",
                         F.when(F.col("claim_date") > F.col("date_of_death"),
                                F.datediff("claim_date", "date_of_death")))
             .withColumn("amount_vs_peer", F.round(F.col("amount") / F.col("peer_avg_amount"), 2)))


# --------------------------------------------------------------------------- 2. prompt
def build_prompts(ev, model_name):
    evidence = F.to_json(F.struct(
        "claim_id", "patient_id", "provider_id", "provider_name", "specialty",
        F.col("claim_date").cast("string").alias("claim_date"), "diagnosis_code", "procedure_code",
        F.col("amount").cast("double").alias("amount"), "status", "fraud_type", "detection_source",
        F.col("date_of_death").cast("string").alias("date_of_death"), "days_after_death",
        "identical_copies", F.col("peer_avg_amount").cast("double").alias("peer_avg_amount"),
        "amount_vs_peer", "provider_flagged_claims", "provider_total_claims",
        F.col("rationale").alias("rule_rationale")))
    user_prompt = F.concat(F.lit("Flagged claim evidence (JSON):\n"), evidence,
                           F.lit("\nExplain the fraud signal and recommend an action."))
    return (ev.withColumn("evidence_json", evidence)
              .withColumn("prompt", user_prompt)
              .withColumn("prompt_hash", F.sha2(F.concat_ws("|", F.lit(PROMPT_VERSION), F.lit(model_name),
                                                            F.lit(SYSTEM_PROMPT), user_prompt), 256)))


# --------------------------------------------------------------------------- 3. the "LLM"
def make_llm_udf(mode, model, endpoint_url, fail_rate, latency_ms, max_retries, temperature, api_key="",
                 hybrid=False, json_mode=True):
    """Returns a UDF(prompt, evidence_json) -> LLM_RESULT. Everything inside runs on executors."""

    def simulate(evidence_json, prompt, attempt, inject_failures=True):
        import hashlib, json, random
        e = json.loads(evidence_json)
        seed = int(hashlib.sha256((e["claim_id"] + PROMPT_VERSION).encode()).hexdigest()[:12], 16)
        rnd = random.Random(seed + attempt)
        if inject_failures and rnd.random() < fail_rate:                       # simulated 429 / timeout
            raise RuntimeError("simulated rate limit (HTTP 429)")
        ft, src = e.get("fraud_type"), e.get("detection_source")
        rule_hit = src in ("RULE", "RULE+LABEL")
        amt, peer, ratio = e.get("amount") or 0, e.get("peer_avg_amount"), e.get("amount_vs_peer")
        prov_rate = (e.get("provider_flagged_claims") or 0) / max(e.get("provider_total_claims") or 1, 1)
        cid, pid = e["claim_id"], e.get("provider_name") or e.get("provider_id")

        if ft == "Phantom Billing" and e.get("days_after_death"):
            score = 0.93
            text = (f"Claim {cid} bills a {e['procedure_code']} service on {e['claim_date']}, "
                    f"{e['days_after_death']} days after the patient's recorded date of death ({e['date_of_death']}). "
                    "A service cannot be rendered to a deceased beneficiary, which is a strong phantom-billing signal.")
        elif ft == "Phantom Billing":
            score = 0.72
            text = (f"Claim {cid} was confirmed as phantom billing by the special investigations unit, but the "
                    "patient has no recorded date of death, so the data alone does not prove the service was "
                    "never rendered. Medical-record and attendance verification are needed.")
        elif ft == "Duplicate Claims":
            score = 0.88 if (e.get("identical_copies") or 1) > 1 else 0.62
            text = (f"Claim {cid} matches {max((e.get('identical_copies') or 1) - 1, 1)} other submission(s) with the "
                    f"same patient, provider, date, diagnosis {e['diagnosis_code']}, procedure {e['procedure_code']} "
                    f"and amount ${amt:,.0f}. Paying it would reimburse the same service twice.")
        elif ft == "Upcoding":
            score = min(0.95, 0.62 + 0.12 * max((ratio or 1) - 1, 0))
            text = (f"Claim {cid} bills procedure {e['procedure_code']} for diagnosis {e['diagnosis_code']}, which "
                    f"normally supports a lower-complexity service ({e.get('rule_rationale') or 'coding rule'}). "
                    + (f"At ${amt:,.0f} it is {ratio}x the peer average of ${peer:,.0f}. " if peer else ""))
        elif ft == "Unnecessary Procedures":
            score = min(0.9, 0.58 + 0.1 * max((ratio or 1) - 1, 0))
            text = (f"Claim {cid} bills {e['procedure_code']} for diagnosis {e['diagnosis_code']}; "
                    f"{e.get('rule_rationale') or 'the procedure is not clinically indicated'}. "
                    "There is no supporting diagnosis for this test, so medical necessity is not established.")
        else:
            score, text = 0.5, f"Claim {cid} was flagged as {ft}."

        if src == "RULE+LABEL":
            score += 0.04
        if prov_rate >= 0.25:
            score += 0.04
            text += f" Provider {pid} has {e['provider_flagged_claims']} flagged claims, a pattern worth auditing."
        score = round(min(score + rnd.uniform(-0.02, 0.02), 0.99), 3)
        level = "HIGH" if score >= 0.85 else "MEDIUM" if score >= 0.65 else "LOW"
        action = {"HIGH": "Deny payment and refer to the Special Investigations Unit",
                  "MEDIUM": "Pend the claim and request medical records",
                  "LOW": "Pay and add the provider to watch-list monitoring"}[level]
        conf = round(min(0.97, (0.82 if rule_hit else 0.64) + rnd.uniform(0, 0.08)), 3)
        out = {"risk_level": level, "risk_score": score, "recommended_action": action,
               "confidence": conf, "explanation": text.strip()}
        return json.dumps(out), len(prompt) // 4 + 120, len(text) // 4 + 40

    def call_endpoint(prompt, system=SYSTEM_PROMPT):
        import json, os, urllib.request
        key = os.environ.get("LLM_API_KEY") or api_key   # executor env wins; else the key shipped with the UDF
        req_body = {"model": model, "temperature": temperature, "max_tokens": 300,
                    "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}]}
        if json_mode:
            req_body["response_format"] = {"type": "json_object"}
        body = json.dumps(req_body).encode()
        req = urllib.request.Request(endpoint_url, data=body, method="POST",
                                     headers={"Content-Type": "application/json",
                                              **({"Authorization": f"Bearer {key}"} if key else {})})
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read())
        usage = data.get("usage", {})
        return (data["choices"][0]["message"]["content"],
                usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0))

    def llm(prompt, evidence_json):
        import json, re, time as _t
        start, err = _t.time(), None
        for attempt in range(1, max_retries + 1):
            try:
                if mode == "mock":
                    if latency_ms:
                        _t.sleep(latency_ms / 1000.0)
                    content, pt, ct = simulate(evidence_json, prompt, attempt)
                elif hybrid:   # Spark decides score / level / action; the model only writes the explanation
                    base = json.loads(simulate(evidence_json, prompt, 0, inject_failures=False)[0])
                    content, pt, ct = call_endpoint(prompt, system=HYBRID_PROMPT)
                    m = re.search(r"\{.*\}", content, re.S)
                    text = json.loads(m.group(0) if m else content).get("explanation")
                    if not text:
                        raise ValueError("no explanation in model output")
                    content = json.dumps({**base, "explanation": text.strip()})
                else:
                    content, pt, ct = call_endpoint(prompt)
                m = re.search(r"\{.*\}", content, re.S)          # tolerate prose around the JSON
                o = json.loads(m.group(0) if m else content)
                return (float(o.get("risk_score", 0)), str(o.get("risk_level", "")).upper(),
                        o.get("recommended_action"), float(o.get("confidence", 0)), o.get("explanation"),
                        "ok", attempt, int(pt), int(ct), int((_t.time() - start) * 1000), None)
            except Exception as e:                             # retry with backoff
                err = f"{type(e).__name__}: {e}"[:300]
                if attempt < max_retries:
                    _t.sleep(min(2 ** attempt, 10) if mode == "endpoint" else 0)
        return (None, None, None, None, None, "error", max_retries, 0, 0, int((_t.time() - start) * 1000), err)

    return F.udf(llm, LLM_RESULT)


# --------------------------------------------------------------------------- 4. write (MERGE)
def read_api_key(a):
    """Endpoint token for --mode endpoint: $LLM_API_KEY, else --api-key-file. Sent to the executors inside the UDF."""
    if os.environ.get("LLM_API_KEY"):
        return os.environ["LLM_API_KEY"].strip()
    if a.api_key_file and os.path.exists(os.path.expanduser(a.api_key_file)):
        return open(os.path.expanduser(a.api_key_file)).read().strip()
    return ""


def write_results(spark, df):
    if not spark.catalog.tableExists(TARGET):
        df.writeTo(TARGET).using("iceberg").tableProperty("format-version", "3").createOrReplace()
        return
    stg = f"{DB}.stg_" + TARGET.split(".")[-1]                       # Spark 4.1: MERGE source must be a table
    df.writeTo(stg).using("iceberg").createOrReplace()
    spark.sql(f"""MERGE INTO {TARGET} t USING {stg} s ON t.claim_id = s.claim_id
                  WHEN MATCHED THEN UPDATE SET *
                  WHEN NOT MATCHED THEN INSERT *""")


def main():
    global TARGET
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["mock", "endpoint"], default="mock")
    ap.add_argument("--model", default="mock-llm-fraud-v1")
    ap.add_argument("--endpoint-url", default=None, help="OpenAI-compatible .../v1/chat/completions URL")
    ap.add_argument("--parallelism", type=int, default=8, help="concurrent LLM calls (partitions)")
    ap.add_argument("--max-retries", type=int, default=3)
    ap.add_argument("--fail-rate", type=float, default=0.05, help="mock only: share of simulated call failures")
    ap.add_argument("--latency-ms", type=int, default=0, help="mock only: simulated latency per call")
    ap.add_argument("--temperature", type=float, default=0.0)
    ap.add_argument("--limit", type=int, default=0, help="process at most N claims (0 = all)")
    ap.add_argument("--full-refresh", action="store_true", help="re-run every claim, ignoring unchanged prompts")
    ap.add_argument("--cost-per-1k-tokens", type=float, default=0.002, help="for the cost estimate only")
    ap.add_argument("--connect", default=None, help="CDE Spark Connect session name")
    ap.add_argument("--min-claim-id", default=None,
                    help="only analyse claims with claim_id >= this (e.g. a new batch); others keep their current analysis")
    ap.add_argument("--hybrid", action="store_true",
                    help="endpoint mode: Spark keeps risk score/level/action, the model writes only the explanation")
    ap.add_argument("--no-json-mode", action="store_true", help="do not send response_format=json_object")
    ap.add_argument("--target", default=TARGET, help="output table (e.g. healthcare.fraud_llm_analysis_trial)")
    ap.add_argument("--api-key-file", default=None, help="file holding the endpoint bearer token (driver side)")
    a = ap.parse_args()
    TARGET = a.target
    if a.mode == "endpoint" and not a.endpoint_url:
        raise SystemExit("--endpoint-url is required with --mode endpoint")
    model = a.model if (a.mode == "endpoint" or a.model != "mock-llm-fraud-v1") else "mock-llm-fraud-v1"
    label = f"{model}+spark-scores" if (a.mode == "endpoint" and a.hybrid) else model

    spark = get_spark(a.connect)
    t0 = time.time()
    prompts = build_prompts(build_evidence(spark), label)
    total = prompts.count()

    todo = prompts
    if spark.catalog.tableExists(TARGET) and not a.full_refresh:
        done = spark.table(TARGET).filter("status = 'ok'").select("claim_id", "prompt_hash")
        todo = prompts.join(done, ["claim_id", "prompt_hash"], "left_anti")   # only new / changed prompts
    if a.min_claim_id:
        todo = todo.filter(F.col("claim_id") >= a.min_claim_id)
    if a.limit:
        todo = todo.orderBy("claim_id").limit(a.limit)
    n = todo.count()
    print(f"[llm] flagged claims={total}  to process={n}  skipped (unchanged)={total - n}  mode={a.mode} model={label}")

    if n:
        udf = make_llm_udf(a.mode, model, a.endpoint_url, a.fail_rate, a.latency_ms, a.max_retries, a.temperature,
                           api_key=read_api_key(a), hybrid=a.hybrid, json_mode=not a.no_json_mode)
        res = (todo.repartition(a.parallelism)
                   .withColumn("r", udf("prompt", "evidence_json"))
                   .select("claim_id", "fraud_type", "detection_source", F.col("amount").cast("double").alias("amount"),
                           "r.risk_score", "r.risk_level", "r.recommended_action", "r.confidence", "r.explanation",
                           "evidence_json", "prompt", "prompt_hash",
                           F.lit(PROMPT_VERSION).alias("prompt_version"), F.lit(label).alias("model_name"),
                           F.lit(a.mode).alias("mode"), "r.status", "r.attempts", "r.prompt_tokens",
                           "r.completion_tokens", "r.latency_ms", "r.error",
                           F.current_timestamp().alias("generated_at")))
        write_results(spark, res)

    # drop analyses for claims that are no longer flagged
    stale = spark.table(TARGET).select("claim_id").join(prompts.select("claim_id"), "claim_id", "left_anti")
    if stale.limit(1).count():
        stale.writeTo(f"{DB}.stg_fraud_llm_stale").using("iceberg").createOrReplace()
        spark.sql(f"MERGE INTO {TARGET} t USING {DB}.stg_fraud_llm_stale s ON t.claim_id = s.claim_id "
                  "WHEN MATCHED THEN DELETE")

    out = spark.table(TARGET)
    print(f"[llm] {TARGET} rows={out.count()}  (flagged claims={total})")
    out.groupBy("status").agg(F.count("*").alias("n"), F.round(F.avg("attempts"), 2).alias("avg_attempts")).show()
    out.groupBy("risk_level", "recommended_action").count().orderBy("risk_level").show(truncate=False)
    out.groupBy("fraud_type").agg(F.count("*").alias("n"), F.round(F.avg("risk_score"), 3).alias("avg_risk"),
                                  F.round(F.avg("confidence"), 3).alias("avg_conf")).orderBy("fraud_type").show(truncate=False)
    tok = out.agg(F.sum("prompt_tokens").alias("p"), F.sum("completion_tokens").alias("c")).first()
    p, c = tok["p"] or 0, tok["c"] or 0
    print(f"[llm] tokens prompt={p} completion={c}  est. cost=${(p + c) / 1000 * a.cost_per_1k_tokens:,.2f} "
          f"at ${a.cost_per_1k_tokens}/1k tokens")
    out.filter("status = 'ok'").orderBy(F.desc("risk_score")).select(
        "claim_id", "fraud_type", "risk_level", "risk_score", "explanation").show(3, truncate=False)
    errors = out.filter("status = 'error'").count()
    print(f"[check] {'OK ' if out.count() == total else 'DIFF'} fraud_llm_analysis rows: actual={out.count()} expected={total}")
    print(f"[check] {'OK ' if errors == 0 else 'WARN'} llm errors after retries: {errors}")
    print(f"===== llm done in {time.time() - t0:.0f}s =====")
    if not a.connect:
        spark.stop()


if __name__ == "__main__":
    main()
