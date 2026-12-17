"""Data access for the CAI agent and Fraud Case Console (healthcare Iceberg tables over CDE Spark Connect).

Every function takes a SparkSession and returns plain Python / pandas objects.
Investigator decisions are appended (full audit history) to healthcare.fraud_case_reviews.
"""
import datetime as dt
import json
import uuid

from pyspark.sql import Window as W, functions as F, types as T

DB = "healthcare"
REVIEWS = f"{DB}.fraud_case_reviews"
DECISIONS = ["CONFIRMED_FRAUD", "REFERRED_SIU", "NEEDS_INFO", "FALSE_POSITIVE"]


def _pd(df):
    """Spark Connect toPandas() attaches plan metrics in .attrs; drop them so Streamlit can serialise."""
    out = df.toPandas()
    out.attrs = {}
    return out


def ensure_reviews_table(spark):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {REVIEWS} (
        review_id string, claim_id string, decision string, notes string, reviewer string,
        source string, reviewed_at timestamp) USING iceberg TBLPROPERTIES ('format-version'='3')""")


def _latest_reviews(spark):
    ensure_reviews_table(spark)
    w = W.partitionBy("claim_id").orderBy(F.col("reviewed_at").desc())
    return (spark.table(REVIEWS).withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
            .select("claim_id", F.col("decision").alias("review_decision"), F.col("reviewer").alias("reviewed_by"),
                    "reviewed_at", F.col("notes").alias("review_notes")))


def cases_df(spark):
    """gold_fraud_cases + LLM analysis + latest review: one row per flagged claim."""
    g = spark.table(f"{DB}.gold_fraud_cases")
    l = spark.table(f"{DB}.fraud_llm_analysis").select(
        "claim_id", "risk_score", "risk_level", "recommended_action", "confidence", "explanation", "evidence_json")
    return (g.join(l, "claim_id", "left").join(_latest_reviews(spark), "claim_id", "left")
             .withColumn("review_status", F.coalesce("review_decision", F.lit("OPEN"))))


def kpis(spark):
    c = cases_df(spark)
    r = c.agg(F.count("*").alias("cases"), F.sum("amount").alias("amount"), F.avg("amount").alias("avg_amount"),
              F.sum((F.col("risk_level") == "HIGH").cast("int")).alias("high_risk"),
              F.sum((F.col("review_status") != "OPEN").cast("int")).alias("reviewed"),
              F.sum((F.col("review_status") == "CONFIRMED_FRAUD").cast("int")).alias("confirmed"),
              F.sum((F.col("review_status") == "REFERRED_SIU").cast("int")).alias("referred"),
              F.sum((F.col("review_status") == "FALSE_POSITIVE").cast("int")).alias("false_positive"),
              F.sum(F.when(F.col("review_status").isin("CONFIRMED_FRAUD", "REFERRED_SIU"), F.col("amount"))
                    ).alias("amount_actioned")).first().asDict()
    r = {k: (v or 0) for k, v in r.items()}
    r["open"] = r["cases"] - r["reviewed"]
    return r


def breakdown(spark, dim, top=None):
    c = cases_df(spark).groupBy(dim).agg(F.count("*").alias("cases"), F.round(F.sum("amount"), 0).alias("amount"))
    c = c.orderBy(F.desc("cases")) if dim != "claim_month" else c.orderBy(dim)
    if top:
        c = c.limit(top)
    return _pd(c)


def case_queue(spark, risk_levels=None, fraud_types=None, statuses=None, provider_id=None, search=None,
               min_amount=None, limit=200):
    c = cases_df(spark)
    if risk_levels:
        c = c.filter(F.col("risk_level").isin(list(risk_levels)))
    if fraud_types:
        c = c.filter(F.col("fraud_type").isin(list(fraud_types)))
    if statuses:
        c = c.filter(F.col("review_status").isin(list(statuses)))
    if provider_id:
        c = c.filter(F.col("provider_id") == provider_id.upper())
    if min_amount:
        c = c.filter(F.col("amount") >= float(min_amount))
    if search:
        s = search.strip().upper()
        c = c.filter(F.upper("claim_id").contains(s) | F.upper("provider_id").contains(s) |
                     F.upper("patient_id").contains(s) | F.upper("provider_name").contains(s))
    return _pd(c.orderBy(F.desc_nulls_last("risk_score"), F.desc("amount")).limit(limit)
             .select("claim_id", "risk_level", "risk_score", "fraud_type", "detection_source", "amount",
                     "provider_id", "provider_name", "specialty", "claim_date", "review_status",
                     "recommended_action"))


def claim_detail(spark, claim_id):
    cid = claim_id.strip().upper()
    rows = cases_df(spark).filter(F.col("claim_id") == cid).limit(1).collect()
    if not rows:
        g = spark.table(f"{DB}.gold_fraud_detection").filter(F.col("claim_id") == cid).limit(1).collect()
        return {"claim_id": cid, "found": bool(g), "is_flagged": False,
                **({k: str(v) for k, v in g[0].asDict().items()} if g else {})}
    d = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in rows[0].asDict().items()}
    d["evidence"] = json.loads(d.pop("evidence_json") or "{}")
    d["found"], d["is_flagged"] = True, True
    ensure_reviews_table(spark)
    d["review_history"] = [
        {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.asDict().items()}
        for r in spark.table(REVIEWS).filter(F.col("claim_id") == cid).orderBy(F.desc("reviewed_at")).collect()]
    return d


def provider_profile(spark, provider_id):
    pid = provider_id.strip().upper()
    g = spark.table(f"{DB}.gold_fraud_detection").filter(F.col("provider_id") == pid)
    head = g.select("provider_id", "provider_name", "specialty", "provider_state").limit(1).collect()
    if not head:
        return {"provider_id": pid, "found": False}
    tot = g.agg(F.count("*").alias("claims"), F.sum(F.col("is_flagged").cast("int")).alias("flagged"),
                F.round(F.sum("amount"), 0).alias("billed"),
                F.round(F.sum(F.when(F.col("is_flagged"), F.col("amount"))), 0).alias("flagged_amount")).first()
    by_type = {r["fraud_type"]: r["count"] for r in g.filter("is_flagged").groupBy("fraud_type").count().collect()}
    peers = (spark.table(f"{DB}.gold_fraud_detection").filter(F.col("specialty") == head[0]["specialty"])
             .groupBy("provider_id").agg((F.sum(F.col("is_flagged").cast("int")) / F.count("*")).alias("rate")))
    peer_rate = peers.agg(F.avg("rate")).first()[0] or 0
    rate = (tot["flagged"] or 0) / max(tot["claims"], 1)
    return {**head[0].asDict(), "found": True, "claims": tot["claims"], "flagged": tot["flagged"],
            "flag_rate": round(rate, 3), "specialty_avg_flag_rate": round(peer_rate, 3),
            "billed": float(tot["billed"] or 0), "flagged_amount": float(tot["flagged_amount"] or 0),
            "flagged_by_type": by_type}


def record_review(spark, claim_id, decision, notes="", reviewer="investigator", source="ui"):
    decision = decision.strip().upper()
    if decision not in DECISIONS:
        raise ValueError(f"decision must be one of {DECISIONS}")
    ensure_reviews_table(spark)
    row = [(str(uuid.uuid4()), claim_id.strip().upper(), decision, notes or "", reviewer, source,
            dt.datetime.now(dt.timezone.utc).replace(tzinfo=None))]
    schema = T.StructType([T.StructField(n, t) for n, t in [
        ("review_id", T.StringType()), ("claim_id", T.StringType()), ("decision", T.StringType()),
        ("notes", T.StringType()), ("reviewer", T.StringType()), ("source", T.StringType()),
        ("reviewed_at", T.TimestampType())]])
    spark.createDataFrame(row, schema).writeTo(REVIEWS).append()
    return {"claim_id": row[0][1], "decision": decision, "review_id": row[0][0]}


def recent_reviews(spark, limit=100):
    ensure_reviews_table(spark)
    return _pd(spark.table(REVIEWS).orderBy(F.desc("reviewed_at")).limit(limit))


def last_reset_epoch(spark):
    """Unix time of the last demo reset (healthcare.demo_resets, written by --step reset), or 0."""
    tbl = f"{DB}.demo_resets"
    if not spark.catalog.tableExists(tbl):
        return 0
    r = spark.sql(f"SELECT max(reset_epoch) AS e FROM {tbl}").collect()
    return int(r[0]["e"] or 0)
