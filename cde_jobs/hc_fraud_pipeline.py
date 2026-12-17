#!/usr/bin/env python3
"""
Healthcare claims fraud pipeline: CDE Spark jobs (Spark 4.x + Iceberg, default catalog).

The same file runs as a CDE batch job or over a CDE Spark Connect session.

  --step load         data/*.csv (CDE resource or local repo) -> raw healthcare.*_10k (all columns as strings)
  --step silver       raw healthcare.*_10k -> silver_patients / silver_providers / silver_claims
                      (+ silver_claims_rejects, ref_dx_proc_rules)
  --step gold         silver -> gold_fraud_detection (all claims + rule flags)
                             -> gold_fraud_cases     (flagged only, amount as double for CDV)
  --step explain      gold -> fraud_explanations (mocked LLM Python UDF, MERGE, Iceberg v3)
  --step incremental  new + corrected claims -> claims_incoming -> MERGE silver_claims -> gold -> explain
  --step all          silver, gold, explain (full rebuild back to the 10k baseline)

Over Spark Connect:  python hc_fraud_pipeline.py --step all --connect mpitta-spark-session
As a CDE job:        application file = this script, arguments: --step silver   (or gold / explain / ...)
"""
import argparse
import csv
import datetime as dt
import os
import random
import sys
import time

from pyspark.sql import SparkSession, Window as W, functions as F, types as T

DB = "healthcare"
SRC = {"patients": "patients_10k", "providers": "providers_10k", "claims": "claims_10k"}
FORMAT_VERSION = "3"

# (diagnosis_code, procedure_code, rule_type, rationale)
RULES = [
    ("E78.2", "99215", "Upcoding", "Level-5 office visit for routine hyperlipidemia"),
    ("M54.5", "99215", "Upcoding", "Level-5 office visit for low back pain"),
    ("R51", "99285", "Upcoding", "Level-5 ER visit for headache"),
    ("I10", "73721", "Upcoding", "MRI billed for uncomplicated hypertension"),
    ("E78.2", "93005", "Unnecessary Procedures", "ECG not indicated for hyperlipidemia alone"),
    ("J45.909", "87088", "Unnecessary Procedures", "Urine culture not indicated for asthma"),
    ("R51", "73721", "Unnecessary Procedures", "Knee MRI not indicated for headache"),
]
CDV_COLS = ["claim_id", "patient_id", "provider_id", "provider_name", "specialty", "provider_state",
            "patient_age", "insurance_provider", "claim_date", "claim_month", "diagnosis_code",
            "procedure_code", "status", "fraud_type", "detection_source"]
RAW_CLAIM_COLS = ["claim_id", "patient_id", "provider_id", "claim_date", "diagnosis_code", "procedure_code",
                  "amount", "is_fraud", "fraud_type", "fraud_description", "status"]
BASELINE = {"silver_patients": 2000, "silver_providers": 200, "silver_claims": 10000,
            "cases": 1604, "total": 2339746.0, "avg": 1458.69}


# --------------------------------------------------------------------------- helpers
def get_spark(connect_session=None):
    if connect_session == "cai":          # reuse the shared hc-fraud-cai Spark Connect session (CAI bootstrap)
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "cai"))
        import bootstrap
        spark = bootstrap.get_spark()
    elif connect_session:
        from cde import CDESparkConnectSession
        spark = CDESparkConnectSession.builder.sessionName(connect_session).get()
    else:
        spark = SparkSession.builder.appName("hc-fraud-pipeline").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")                 # bad values -> NULL, never a failed job
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    return spark


def t(name):
    return f"{DB}.{name}"


def write_iceberg(spark, df, name):
    """Atomic create-or-replace as Iceberg v3, falling back to v2 where v3 is unsupported."""
    try:
        df.writeTo(t(name)).using("iceberg").tableProperty("format-version", FORMAT_VERSION).createOrReplace()
    except Exception as e:
        if "format" not in str(e).lower():
            raise
        print(f"[warn] format-version {FORMAT_VERSION} rejected for {t(name)}, using 2: {str(e)[:200]}")
        df.writeTo(t(name)).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    n = spark.table(t(name)).count()
    print(f"[write] {t(name)} rows={n}")
    return n


def stage(spark, df, name):
    """Materialise a MERGE source as a real Iceberg table.

    Spark 4.1 cannot plan MERGE INTO when the source is a temp view built on another
    Iceberg table ("No plan for TableReference"); merging from a table name works.
    """
    staged = f"stg_{name}"
    df.writeTo(t(staged)).using("iceberg").createOrReplace()
    return t(staged)


def s(c):   # trimmed string from any source type; '' -> NULL
    v = F.trim(F.col(c).cast("string"))
    return F.when(v == "", None).otherwise(v)


def d(c):   # date from string / date / timestamp
    return F.to_date(F.substring(s(c), 1, 10), "yyyy-MM-dd")


def b(c):   # boolean from True/False/1/0/yes/boolean
    return F.coalesce(F.lower(s(c)).isin("true", "t", "1", "yes"), F.lit(False))


def check(label, actual, expected):
    ok = "OK " if actual == expected else "DIFF"
    print(f"[check] {ok} {label}: actual={actual} expected={expected}")


# --------------------------------------------------------------------------- load (raw)
RESOURCE_NAME = "hc_fraud_pipeline"


def find_data_dir(explicit=None):
    """Locate the CSVs: --data-dir, the mounted CDE resource, or the repo's data/ folder."""
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = ([explicit] if explicit else []) + [
        f"/app/mount/resources/{RESOURCE_NAME}/data", "/app/mount/data",
        f"/app/mount/resources/{RESOURCE_NAME}", "/app/mount",
        os.path.join(here, "data"), os.path.join(here, "..", "data"), "data"]
    for c in candidates:
        if os.path.exists(os.path.join(c, "claims_10k.csv")):
            return c
    for root, _, files in os.walk("/app/mount"):
        if "claims_10k.csv" in files:
            return root
    raise FileNotFoundError(f"claims_10k.csv not found; looked in {candidates} and /app/mount")


def read_csv_as_strings(spark, path):
    """Read a CSV on the driver (works for CDE resources and over Spark Connect); every column a string."""
    with open(path, newline="") as f:
        rows = list(csv.reader(f))
    header, data = [h.strip() for h in rows[0]], [r for r in rows[1:] if r]
    schema = T.StructType([T.StructField(h, T.StringType(), True) for h in header])
    return spark.createDataFrame(data, schema)


def step_load(spark, a):
    data_dir = find_data_dir(a.data_dir)
    print(f"[load] reading CSVs from {data_dir}")
    expected = {"patients": 2000, "providers": 200, "claims": 10000}
    for key, table in SRC.items():
        df = read_csv_as_strings(spark, os.path.join(data_dir, f"{table}.csv"))
        check(table, write_iceberg(spark, df, table), expected[key])


# --------------------------------------------------------------------------- silver
def clean_claims(raw):
    ft = s("fraud_type")
    df = raw.select(
        F.upper(s("claim_id")).alias("claim_id"),
        F.upper(s("patient_id")).alias("patient_id"),
        F.upper(s("provider_id")).alias("provider_id"),
        d("claim_date").alias("claim_date"),
        F.upper(s("diagnosis_code")).alias("diagnosis_code"),
        s("procedure_code").alias("procedure_code"),
        s("amount").cast("decimal(12,2)").alias("amount"),
        b("is_fraud").alias("label_is_fraud"),
        F.when(ft == "Duplicate Claim", "Duplicate Claims")
         .when(ft == "Unnecessary Procedure", "Unnecessary Procedures")
         .otherwise(ft).alias("label_fraud_type"),
        s("fraud_description").alias("label_fraud_description"),
        s("status").alias("status"),
        F.col("_ingest_ts"))
    latest = W.partitionBy("claim_id").orderBy(F.col("_ingest_ts").desc())
    df = df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")
    valid = (F.col("claim_id").isNotNull() & F.col("patient_id").isNotNull() & F.col("provider_id").isNotNull()
             & F.col("claim_date").isNotNull() & F.col("amount").isNotNull())
    return (df.filter(valid),
            df.filter(~valid).withColumn("_reject_reason", F.lit("missing id/date/amount")))


def step_silver(spark, a):
    p = (spark.table(t(SRC["patients"])).select(
            F.upper(s("patient_id")).alias("patient_id"), s("first_name").alias("first_name"),
            s("last_name").alias("last_name"), s("age").cast("int").alias("age"), s("gender").alias("gender"),
            d("date_of_birth").alias("date_of_birth"), s("insurance_provider").alias("insurance_provider"),
            b("is_deceased").alias("is_deceased"), d("date_of_death").alias("date_of_death"))
         .filter("patient_id IS NOT NULL").dropDuplicates(["patient_id"]))
    check("silver_patients", write_iceberg(spark, p, "silver_patients"), BASELINE["silver_patients"])

    pr = (spark.table(t(SRC["providers"])).select(
            F.upper(s("provider_id")).alias("provider_id"), s("first_name").alias("first_name"),
            s("last_name").alias("last_name"), s("specialty").alias("specialty"), s("city").alias("city"),
            F.upper(s("state")).alias("state"), F.lpad(s("zip_code"), 5, "0").alias("zip_code"))
          .filter("provider_id IS NOT NULL").dropDuplicates(["provider_id"]))
    check("silver_providers", write_iceberg(spark, pr, "silver_providers"), BASELINE["silver_providers"])

    raw = spark.table(t(SRC["claims"])).withColumn("_ingest_ts", F.current_timestamp())
    good, bad = clean_claims(raw)
    check("silver_claims", write_iceberg(spark, good, "silver_claims"), BASELINE["silver_claims"])
    check("silver_claims_rejects", write_iceberg(spark, bad, "silver_claims_rejects"), 0)

    rules = spark.createDataFrame(RULES, "diagnosis_code string, procedure_code string, rule_type string, rationale string")
    check("ref_dx_proc_rules", write_iceberg(spark, rules, "ref_dx_proc_rules"), len(RULES))

    deceased = spark.table(t("silver_patients")).filter("date_of_death IS NOT NULL").count()
    boston = spark.table(t("silver_providers")).filter("zip_code LIKE '0%'").count()
    check("patients with date_of_death", deceased, 66)
    check("zip codes with leading zero restored", boston, 10)


# --------------------------------------------------------------------------- gold (fraud detection)
def step_gold(spark, a):
    c = spark.table(t("silver_claims"))
    p = spark.table(t("silver_patients")).select(
        "patient_id", F.col("age").alias("patient_age"), "insurance_provider", "date_of_death")
    pr = spark.table(t("silver_providers")).select(
        "provider_id", F.concat_ws(" ", "first_name", "last_name").alias("provider_name"),
        "specialty", F.col("state").alias("provider_state"))
    r = spark.table(t("ref_dx_proc_rules")).select("diagnosis_code", "procedure_code", "rule_type")

    signature = W.partitionBy("patient_id", "provider_id", "claim_date", "diagnosis_code",
                              "procedure_code", "amount").orderBy("claim_id")
    g = (c.join(p, "patient_id", "left").join(pr, "provider_id", "left")
          .join(r, ["diagnosis_code", "procedure_code"], "left")
          .withColumn("dup_seq", F.row_number().over(signature))
          # Phantom Billing: service after the patient's date of death
          .withColumn("f_phantom_billing", F.coalesce(F.col("claim_date") > F.col("date_of_death"), F.lit(False)))
          # Duplicate Claims: every copy after the first of an identical claim
          .withColumn("f_duplicate_claim", F.col("dup_seq") > 1)
          # Upcoding / Unnecessary Procedures: diagnosis + procedure pair in the rules table
          .withColumn("f_upcoding", F.coalesce(F.col("rule_type") == "Upcoding", F.lit(False)))
          .withColumn("f_unnecessary_procedure",
                      F.coalesce(F.col("rule_type") == "Unnecessary Procedures", F.lit(False)))
          .withColumn("rule_fraud_type",
                      F.when(F.col("f_phantom_billing"), "Phantom Billing")
                       .when(F.col("f_duplicate_claim"), "Duplicate Claims")
                       .when(F.col("f_upcoding"), "Upcoding")
                       .when(F.col("f_unnecessary_procedure"), "Unnecessary Procedures"))
          .withColumn("fraud_type", F.coalesce(F.col("rule_fraud_type"),
                                               F.when(F.col("label_is_fraud"), F.col("label_fraud_type"))))
          .withColumn("is_flagged", F.col("rule_fraud_type").isNotNull() | F.col("label_is_fraud"))
          .withColumn("detection_source",
                      F.when(F.col("rule_fraud_type").isNotNull() & F.col("label_is_fraud"), "RULE+LABEL")
                       .when(F.col("rule_fraud_type").isNotNull(), "RULE")
                       .when(F.col("label_is_fraud"), "LABEL"))
          .withColumn("claim_month", F.trunc("claim_date", "month"))
          .select("claim_id", "patient_id", "provider_id", "provider_name", "specialty", "provider_state",
                  "patient_age", "insurance_provider", "claim_date", "claim_month", "diagnosis_code",
                  "procedure_code", "amount", "status", "f_phantom_billing", "f_duplicate_claim",
                  "f_upcoding", "f_unnecessary_procedure", "rule_fraud_type", "label_is_fraud",
                  "label_fraud_type", "fraud_type", "is_flagged", "detection_source"))
    write_iceberg(spark, g, "gold_fraud_detection")

    cases = (spark.table(t("gold_fraud_detection")).filter("is_flagged")
             .select(*CDV_COLS, F.col("amount").cast("double").alias("amount")))
    write_iceberg(spark, cases, "gold_fraud_cases")

    gc = spark.table(t("gold_fraud_cases"))
    gc.groupBy("fraud_type", "detection_source").count().orderBy("fraud_type", "detection_source").show(truncate=False)
    k = gc.agg(F.count("*").alias("n"), F.sum("amount").alias("total"), F.round(F.avg("amount"), 2).alias("avg")).first()
    if not a.incremental_run:
        check("fraud cases", k["n"], BASELINE["cases"])
        check("fraud total", k["total"], BASELINE["total"])
        check("fraud avg", k["avg"], BASELINE["avg"])
    else:
        print(f"[gold] cases={k['n']} total={k['total']} avg={k['avg']} (baseline 1604 / 2339746 / 1458.69)")


# --------------------------------------------------------------------------- explain (mocked LLM)
def explain_fraud_llm(claim_id, patient_id, provider_id, claim_date, diagnosis_code, procedure_code, amount, fraud_type):
    if fraud_type == "Phantom Billing":
        return f"Claim {claim_id} was flagged as Phantom Billing because the claim date ({claim_date}) is after the patient's date of death."
    elif fraud_type == "Duplicate Claims":
        return f"Claim {claim_id} was flagged as a Duplicate Claim because the same claim was submitted multiple times for patient {patient_id}."
    elif fraud_type == "Upcoding":
        return f"Claim {claim_id} was flagged as Upcoding because the procedure code ({procedure_code}) is higher-paying than justified by the diagnosis ({diagnosis_code})."
    elif fraud_type == "Unnecessary Procedures":
        return f"Claim {claim_id} was flagged as Unnecessary Procedures because the procedure ({procedure_code}) was not medically necessary for the diagnosis ({diagnosis_code})."
    else:
        return f"Claim {claim_id} was flagged as fraudulent due to {fraud_type}."


def step_explain(spark, a):
    udf = F.udf(explain_fraud_llm, T.StringType())
    args = ["claim_id", "patient_id", "provider_id", "claim_date", "diagnosis_code", "procedure_code", "amount", "fraud_type"]
    src = (spark.table(t("gold_fraud_detection")).filter("is_flagged")
           .select("claim_id", "patient_id", "provider_id", "claim_date", "diagnosis_code", "procedure_code",
                   "amount", "fraud_type", "detection_source",
                   udf(*[F.col(x).cast("string") for x in args]).alias("explanation"),
                   F.lit("mock-llm-v1").alias("model_name"),
                   F.current_timestamp().alias("generated_at")))
    target = t("fraud_explanations")

    if a.rebuild or not spark.catalog.tableExists(target):
        write_iceberg(spark, src, "fraud_explanations")
    else:
        src_tbl = stage(spark, src, "fraud_explanations")
        spark.sql(f"""
            MERGE INTO {target} t USING {src_tbl} s ON t.claim_id = s.claim_id
            WHEN MATCHED AND (NOT (t.fraud_type <=> s.fraud_type) OR NOT (t.amount <=> s.amount))
              THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
        stale = spark.table(target).select("claim_id").join(spark.table(src_tbl).select("claim_id"), "claim_id", "left_anti")
        if stale.limit(1).count():
            stale_tbl = stage(spark, stale, "fraud_explanations_stale")
            spark.sql(f"MERGE INTO {target} t USING {stale_tbl} s ON t.claim_id = s.claim_id WHEN MATCHED THEN DELETE")
        print(f"[merge] {target} rows={spark.table(target).count()}")

    fv = [r[1] for r in spark.sql(f"SHOW TBLPROPERTIES {target}").collect() if r[0] == "format-version"]
    print(f"[explain] {target} format-version={fv[0] if fv else '?'}")
    spark.table(target).groupBy("fraud_type").count().orderBy("fraud_type").show(truncate=False)
    spark.table(target).select("claim_id", "fraud_type", "explanation").orderBy("claim_id").show(3, truncate=False)
    if not a.incremental_run:
        check("fraud_explanations rows", spark.table(target).count(), BASELINE["cases"])


# --------------------------------------------------------------------------- incremental (updates)
def simulate_batch(spark, n, corrections, seed):
    """New unlabelled claims (some fraudulent by rule) + corrections to existing claims."""
    rnd = random.Random(seed)
    c = spark.table(t("silver_claims"))
    legit = [r.asDict() for r in c.filter(~F.col("label_is_fraud")).orderBy(F.rand(seed)).limit(max(n, 1)).collect()]
    dead = [r.asDict() for r in spark.table(t("silver_patients")).filter("date_of_death IS NOT NULL").collect()]
    max_id = c.select(F.max(F.regexp_extract("claim_id", r"(\d+)", 1).cast("int"))).first()[0] or 0
    today, rows = dt.date.today(), []
    for i in range(n):
        base, k = legit[i % len(legit)], rnd.random()
        row = dict(patient_id=base["patient_id"], provider_id=base["provider_id"],
                   diagnosis_code=base["diagnosis_code"], procedure_code=base["procedure_code"],
                   claim_date=today - dt.timedelta(days=rnd.randint(0, 30)), amount=int(base["amount"]))
        if k < 0.10:      # phantom billing: after date of death
            pt = rnd.choice(dead)
            row.update(patient_id=pt["patient_id"],
                       claim_date=pt["date_of_death"] + dt.timedelta(days=rnd.randint(1, 365)))
        elif k < 0.20:    # exact resubmission of an existing claim
            row.update(claim_date=base["claim_date"])
        elif k < 0.30:    # upcoding / unnecessary procedure pair
            dx, px, _, _ = rnd.choice(RULES)
            row.update(diagnosis_code=dx, procedure_code=px, amount=int(row["amount"] * 2.5))
        rows.append([f"C{max_id + i + 1:05d}", row["patient_id"], row["provider_id"], str(row["claim_date"]),
                     row["diagnosis_code"], row["procedure_code"], str(row["amount"]), "False", "", "", "Pending"])
    for r in c.orderBy(F.rand(seed + 1)).limit(corrections).collect():
        rows.append([r["claim_id"], r["patient_id"], r["provider_id"], str(r["claim_date"]), r["diagnosis_code"],
                     r["procedure_code"], str(r["amount"]), str(r["label_is_fraud"]), r["label_fraud_type"] or "",
                     r["label_fraud_description"] or "", "Denied"])
    print(f"[incremental] simulated {n} new claims + {corrections} corrections (seed={seed})")
    return spark.createDataFrame(rows, T.StructType([T.StructField(x, T.StringType()) for x in RAW_CLAIM_COLS]))


def step_incremental(spark, a):
    a.incremental_run = True
    batch_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d%H%M%S")
    seed = a.seed if a.seed is not None else int(time.time())
    if a.new_claims_table:
        raw = spark.table(a.new_claims_table).select([F.col(x).cast("string") for x in RAW_CLAIM_COLS])
    else:
        raw = simulate_batch(spark, a.n, a.corrections, seed)
    raw = raw.withColumn("_ingest_ts", F.current_timestamp()).withColumn("_batch_id", F.lit(batch_id))

    landing = t("claims_incoming")
    if spark.catalog.tableExists(landing):
        raw.select(*spark.table(landing).columns).writeTo(landing).append()
    else:
        write_iceberg(spark, raw, "claims_incoming")

    good, bad = clean_claims(raw)
    rej = t("silver_claims_rejects")
    bad.select(*spark.table(rej).columns).writeTo(rej).append()
    batch_tbl = stage(spark, good, "claims_batch")
    before = spark.table(t("silver_claims")).count()
    spark.sql(f"""
        MERGE INTO {t('silver_claims')} t USING {batch_tbl} s ON t.claim_id = s.claim_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    after = spark.table(t("silver_claims")).count()
    print(f"[incremental] batch {batch_id}: silver_claims {before} -> {after} "
          f"(inserted={after - before}, rejected={bad.count()})")
    step_gold(spark, a)       # duplicate detection needs full history -> atomic gold recompute
    step_explain(spark, a)    # explanations MERGEd: only new/changed fraud rows rewritten


# --------------------------------------------------------------------------- main
# --------------------------------------------------------------------------- demo reset (no LLM calls)
LLM = "fraud_llm_analysis"
LLM_BASELINE = "fraud_llm_analysis_baseline"
RESETS = "demo_resets"
DEMO_TABLES = ["fraud_case_reviews", "fraud_workflow_runs"]   # investigator + agent-workflow decisions/reports


def step_snapshot(spark, a):
    """Save the current Mistral explanations as the baseline that `--step reset` restores (run once on clean data)."""
    n = spark.table(t(LLM)).count()
    cases = spark.table(t("gold_fraud_cases")).count()
    if (n, cases) != (BASELINE["cases"], BASELINE["cases"]) and not a.force:
        raise SystemExit(f"[snapshot] refusing: {LLM}={n}, gold_fraud_cases={cases}, expected {BASELINE['cases']} "
                         "each (reset first, or pass --force)")
    spark.table(t(LLM)).writeTo(t(LLM_BASELINE)).using("iceberg").createOrReplace()
    check(LLM_BASELINE, spark.table(t(LLM_BASELINE)).count(), BASELINE["cases"])


def step_reset(spark, a):
    """Back to the demo baseline with Spark only: silver/gold/explanations from bronze, Mistral explanations from the
    saved baseline, investigator + agent-workflow decisions cleared, and a reset marker for the Console."""
    for fn in (step_silver, step_gold, step_explain):
        print(f"[reset] {fn.__name__}")
        fn(spark, a)
    if spark.catalog.tableExists(t(LLM_BASELINE)):
        spark.sql(f"INSERT OVERWRITE {t(LLM)} SELECT * FROM {t(LLM_BASELINE)}")
        print(f"[reset] {LLM} restored from {LLM_BASELINE}")
    elif spark.catalog.tableExists(t(LLM)):   # no snapshot yet: at least drop the explanations of test claims
        spark.sql(f"DELETE FROM {t(LLM)} WHERE claim_id NOT IN (SELECT claim_id FROM {t('gold_fraud_cases')})")
        print(f"[reset] {LLM}: removed test claims (run --step snapshot once on clean data for an exact restore)")
    for name in DEMO_TABLES:
        if spark.catalog.tableExists(t(name)):
            spark.sql(f"DELETE FROM {t(name)} WHERE true")
            check(f"{name} cleared", spark.table(t(name)).count(), 0)
    for name in [r.tableName for r in spark.sql(f"SHOW TABLES IN {DB}").collect() if r.tableName.startswith("stg_")]:
        spark.sql(f"DROP TABLE IF EXISTS {t(name)}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {t(RESETS)} (reset_at timestamp, reset_epoch bigint, source string) "
              "USING iceberg")
    spark.sql(f"INSERT INTO {t(RESETS)} SELECT current_timestamp(), unix_timestamp(), '{a.source}'")
    print("[reset] marker written: the Console's Agent workflow tab hides runs started before this reset")
    if spark.catalog.tableExists(t(LLM)):
        check(LLM, spark.table(t(LLM)).count(), BASELINE["cases"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--step", required=True, choices=["load", "silver", "gold", "explain", "incremental", "all", "reset", "snapshot"])
    ap.add_argument("--data-dir", default=None, help="folder holding the *_10k.csv files (auto-detected)")
    ap.add_argument("--connect", default=None, help="CDE Spark Connect session name (omit inside a CDE job)")
    ap.add_argument("--rebuild", action="store_true", help="recreate fraud_explanations instead of MERGE")
    ap.add_argument("--new-claims-table", default=None, help="table of new claims (same columns as claims_10k)")
    ap.add_argument("--n", type=int, default=200, help="simulated new claims per incremental run")
    ap.add_argument("--corrections", type=int, default=5, help="simulated corrections per incremental run")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--force", action="store_true", help="snapshot: save even if the counts are not the baseline")
    ap.add_argument("--source", default="cde-job", help="reset: who ran it (written to demo_resets)")
    a = ap.parse_args()
    a.incremental_run = False
    if a.step in ("all", "reset"):
        a.rebuild = True

    spark = get_spark(a.connect)
    steps = {"load": [step_load], "silver": [step_silver], "gold": [step_gold], "explain": [step_explain],
             "incremental": [step_incremental], "all": [step_silver, step_gold, step_explain],
             "reset": [step_reset], "snapshot": [step_snapshot]}
    for fn in steps[a.step]:
        t0 = time.time()
        print(f"===== {fn.__name__} =====")
        fn(spark, a)
        print(f"===== {fn.__name__} done in {time.time() - t0:.0f}s =====")
    if not a.connect:
        spark.stop()


if __name__ == "__main__":
    main()
