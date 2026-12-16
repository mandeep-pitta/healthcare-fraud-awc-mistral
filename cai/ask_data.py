"""Ask the healthcare fraud data in plain English: text-to-SQL with a Cloudera AI Inference model.

  question ─► prompt (schema of the session view `fraud_cases` + rules) ─► SQL model (e.g. defog/llama-3-sqlcoder-8b)
           ─► read-only guard ─► Spark SQL on CDE Spark Connect ─► pandas result (+ the SQL that produced it)

A small SQL model does much better on ONE wide, well-commented table than on a normalised schema, so every
session gets a temp view `fraud_cases`: flagged claim + provider/state + patient + LLM risk + latest review.
If Spark rejects a query, the error and the valid column list go back to the model for one repair attempt.

Configuration (environment variables; in CAI set them as project env vars):
  SQL_LLM_URL      OpenAI-compatible base URL, e.g. https://<caii>/namespaces/<ns>/endpoints/llama-3-sqlcoder-8b/openai/v1
  SQL_LLM_MODEL    model id, e.g. defog/llama-3-sqlcoder-8b
  SQL_LLM_API_KEY  bearer token (or SQL_LLM_API_KEY_FILE, default ~/.cai/inference_token)

Usage:
  from ask_data import ask
  r = ask(spark, "Which 5 providers have the most flagged claims?")
  r["sql"], r["df"]
CLI:
  python cai/ask_data.py "Which specialties have the highest total flagged amount?"
"""
import json
import logging
import os
import re
import time
import urllib.request

logging.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL)   # pyspark logs every failed query

DB = "healthcare"
VIEW = "fraud_cases"
ALL_CLAIMS = f"{DB}.gold_fraud_detection"   # every claim, flagged or not (for rates / denominators)
VIEW_SQL = f"""
WITH latest_review AS (
  SELECT claim_id, decision FROM (
    SELECT claim_id, decision, row_number() OVER (PARTITION BY claim_id ORDER BY reviewed_at DESC) AS rn
    FROM {DB}.fraud_case_reviews) WHERE rn = 1)
SELECT g.claim_id, g.patient_id, g.provider_id, g.provider_name, g.specialty, g.provider_state AS state, pr.city,
       g.patient_age, g.insurance_provider, p.is_deceased, p.date_of_death,
       g.claim_date, g.claim_month AS month_start, year(g.claim_date) AS claim_year, g.diagnosis_code, g.procedure_code,
       g.amount, g.fraud_type, g.detection_source,
       l.risk_level, l.risk_score, l.recommended_action, l.confidence,
       coalesce(r.decision, 'OPEN') AS review_status
FROM {DB}.gold_fraud_cases g
LEFT JOIN {DB}.fraud_llm_analysis l ON g.claim_id = l.claim_id
LEFT JOIN {DB}.silver_patients p ON g.patient_id = p.patient_id
LEFT JOIN {DB}.silver_providers pr ON g.provider_id = pr.provider_id
LEFT JOIN latest_review r ON g.claim_id = r.claim_id
"""
COLUMN_NOTES = {
    "amount": "billed amount in USD",
    "month_start": "first day of the claim month (DATE); use it for monthly results",
    "claim_year": "year of claim_date",
    "fraud_type": "'Phantom Billing', 'Duplicate Claims', 'Upcoding' or 'Unnecessary Procedures'",
    "detection_source": "'RULE', 'LABEL' or 'RULE+LABEL'",
    "risk_level": "'HIGH', 'MEDIUM' or 'LOW' (LLM analysis)",
    "risk_score": "0 to 1 (LLM analysis)",
    "review_status": "'OPEN', 'CONFIRMED_FRAUD', 'REFERRED_SIU', 'NEEDS_INFO' or 'FALSE_POSITIVE'",
    "state": "provider US state code, e.g. 'TX'",
    "specialty": "provider specialty, e.g. 'Cardiology'",
    "is_deceased": "TRUE if the patient has died",
}
FORBIDDEN = re.compile(r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|call|set|use|"
                       r"refresh|cache|uncache|load|add|msck|replace|overwrite)\b", re.I)


# --------------------------------------------------------------------------- configuration
def _settings():
    url = os.environ.get("SQL_LLM_URL", "").rstrip("/")
    model = os.environ.get("SQL_LLM_MODEL", "")
    key = os.environ.get("SQL_LLM_API_KEY", "")
    key_file = os.path.expanduser(os.environ.get("SQL_LLM_API_KEY_FILE", "~/.cai/inference_token"))
    if not key and os.path.exists(key_file):
        key = open(key_file).read().strip()
    if not (url and model and key):
        raise RuntimeError("set SQL_LLM_URL, SQL_LLM_MODEL and SQL_LLM_API_KEY (or SQL_LLM_API_KEY_FILE)")
    return url, model, key


def configured():
    try:
        _settings()
        return True
    except RuntimeError:
        return False


# --------------------------------------------------------------------------- schema context
_prepared = {}


def _ddl(name, df, notes, header):
    cols = []
    for f in df.schema.fields:
        c = f"  {f.name} {f.dataType.simpleString().upper()}"
        cols.append(c + (f" -- {notes[f.name]}" if f.name in notes else ""))
    return f"-- {header}\nCREATE TABLE {name} (\n" + ",\n".join(cols) + "\n);"


def prepare(spark):
    """Create the session view `fraud_cases`; return (schema text for the prompt, set of view columns)."""
    key = id(spark)
    if key in _prepared:
        return _prepared[key]
    from fraud_data import ensure_reviews_table
    ensure_reviews_table(spark)
    spark.sql(VIEW_SQL).createOrReplaceTempView(VIEW)
    view = spark.table(VIEW)
    all_claims = spark.table(ALL_CLAIMS).select("claim_id", "provider_id", "specialty", "provider_state",
                                                "claim_date", "amount", "is_flagged", "fraud_type")
    text = (_ddl(VIEW, view, COLUMN_NOTES,
                 "ONE ROW PER FLAGGED (SUSPECTED FRAUD) CLAIM. Use this table for almost every question.")
            + "\n\n" +
            _ddl(ALL_CLAIMS, all_claims, {"is_flagged": "TRUE for suspected fraud",
                                          "provider_state": "provider US state code"},
                 "EVERY claim, flagged or not. Use only for rates, e.g. the share of claims that are flagged."))
    _prepared[key] = (text, {f.name for f in view.schema.fields})
    return _prepared[key]


def build_prompt(question, ddl, previous_sql=None, error=None, columns=()):
    p = (f"### Task\nGenerate a SQL query to answer [QUESTION]{question}[/QUESTION]\n\n"
         "### Instructions\n"
         "- Use Spark SQL syntax. Write one SELECT statement only; never modify data.\n"
         f"- Query the table {VIEW} unless the question needs claims that were NOT flagged.\n"
         f"- Every row of {VIEW} is already a flagged (suspected fraud) claim: never add a filter for 'flagged'.\n"
         "- For results per month, GROUP BY month_start; per year, use claim_year.\n"
         "- Use only the columns listed in the schema; do not invent columns.\n"
         "- Compare text values exactly as listed in the column comments.\n"
         "- Round money to 2 decimals and give computed columns short aliases.\n"
         "- If the question asks for top/most/highest, ORDER BY descending and LIMIT.\n\n"
         f"### Database Schema\nThe query will run on a database with the following schema:\n{ddl}\n\n")
    if previous_sql and error:
        p += (f"### Previous attempt\nThis query failed:\n{previous_sql}\nError: {error[:300]}\n"
              f"Valid columns of {VIEW}: {', '.join(sorted(columns))}.\nFix the query.\n\n")
    p += (f"### Answer\nGiven the database schema, here is the SQL query that answers "
          f"[QUESTION]{question}[/QUESTION]\n[SQL]\n")
    return p


# --------------------------------------------------------------------------- model call + guard
def _complete(prompt, max_tokens=400):
    url, model, key = _settings()
    body = json.dumps({"model": model, "temperature": 0, "max_tokens": max_tokens,
                       "messages": [{"role": "user", "content": prompt}]}).encode()
    req = urllib.request.Request(url + "/chat/completions", data=body, method="POST",
                                 headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        data = json.loads(resp.read())
    return data["choices"][0]["message"]["content"], data.get("usage", {})


def extract_sql(text):
    t = re.sub(r"```(?:sql)?", "", text, flags=re.I).replace("[/SQL]", "").replace("[SQL]", "").strip()
    m = re.search(r"\b(with|select)\b", t, re.I)
    t = t[m.start():] if m else t
    return t.split(";")[0].strip()


def check_read_only(sql):
    s = re.sub(r"'[^']*'", "''", sql)                                  # ignore string literals
    if not re.match(r"^\s*(select|with)\b", s, re.I):
        raise ValueError("only SELECT / WITH queries are allowed")
    hit = FORBIDDEN.search(s)
    if hit:
        raise ValueError(f"forbidden keyword: {hit.group(0)}")
    ctes = {c.lower() for c in re.findall(r"\b(\w+)\s+as\s*\(", s, re.I)}
    refs = [r.strip("`").lower() for r in re.findall(r"\b(?:from|join)\s+([`\w.]+)", s, re.I)]
    bad = [r for r in refs if r != VIEW and r not in ctes and not r.startswith(f"{DB}.")]
    if bad:
        raise ValueError(f"only {VIEW} and {DB}.* tables may be queried, got {bad}")
    return sql


# --------------------------------------------------------------------------- entry point
def ask(spark, question, max_rows=200, repair=True):
    """Answer a question: returns {question, sql, df (pandas), error, attempts, latency_ms, tokens}."""
    t0, tokens = time.time(), 0
    ddl, columns = prepare(spark)
    sql, error = None, None
    for attempt in ((1, 2) if repair else (1,)):
        content, usage = _complete(build_prompt(question, ddl, sql, error, columns))
        tokens += usage.get("total_tokens", 0) or 0
        sql = extract_sql(content)
        try:
            check_read_only(sql)
            df = spark.sql(sql).limit(max_rows).toPandas()
            df.attrs = {}
            return {"question": question, "sql": sql, "df": df, "error": None, "attempts": attempt,
                    "latency_ms": int((time.time() - t0) * 1000), "tokens": tokens}
        except ValueError as e:                                      # guard violation: never retried
            return {"question": question, "sql": sql, "df": None, "error": f"blocked: {e}", "attempts": attempt,
                    "latency_ms": int((time.time() - t0) * 1000), "tokens": tokens}
        except Exception as e:  # noqa: BLE001 - Spark analysis / runtime error: ask the model to repair once
            error = str(e).split("\n")[0][:500]
    return {"question": question, "sql": sql, "df": None, "error": error, "attempts": 2,
            "latency_ms": int((time.time() - t0) * 1000), "tokens": tokens}


if __name__ == "__main__":
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import bootstrap
    spark = bootstrap.get_spark()
    for q in sys.argv[1:] or ["How many flagged claims are there for each fraud type?"]:
        r = ask(spark, q)
        print(f"\n>>> {q}\n[sql] {r['sql']}\n[{'ok' if r['df'] is not None else 'error'}] attempts={r['attempts']} "
              f"{r['latency_ms']} ms tokens={r['tokens']}")
        print(r["df"].head(10).to_string(index=False) if r["df"] is not None else r["error"])
