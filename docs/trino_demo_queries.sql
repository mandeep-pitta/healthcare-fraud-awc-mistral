-- Trino queries for the demo (Hue / Data Explorer on the Lakehouse Engine).
-- Catalog harmonycatalog, schema healthcare: the same Iceberg tables Spark writes, with no copy.

-- 1. Fraud by scheme (step 4: "same tables, another engine")
SELECT fraud_type, count(*) AS cases, round(sum(amount), 0) AS amount_usd
FROM harmonycatalog.healthcare.gold_fraud_cases
GROUP BY fraud_type
ORDER BY amount_usd DESC;

-- 2. Top 5 providers by flagged dollars
SELECT provider_id, provider_name, specialty, provider_state,
       count(*) AS cases, round(sum(amount), 0) AS flagged_usd
FROM harmonycatalog.healthcare.gold_fraud_cases
GROUP BY provider_id, provider_name, specialty, provider_state
ORDER BY flagged_usd DESC
LIMIT 5;

-- 3. One case: rule result + Spark risk score + Mistral explanation (step 6's claim)
SELECT g.claim_id, g.fraud_type, g.amount, l.risk_level, l.risk_score, l.recommended_action, l.explanation
FROM harmonycatalog.healthcare.gold_fraud_cases g
JOIN harmonycatalog.healthcare.fraud_llm_analysis l ON l.claim_id = g.claim_id
WHERE g.claim_id = 'C05977';

-- 4. Dollars by risk level and recommended action
SELECT l.risk_level, l.recommended_action, count(*) AS cases, round(sum(g.amount), 0) AS amount_usd
FROM harmonycatalog.healthcare.gold_fraud_cases g
JOIN harmonycatalog.healthcare.fraud_llm_analysis l ON l.claim_id = g.claim_id
GROUP BY l.risk_level, l.recommended_action
ORDER BY amount_usd DESC;

-- 5. The audit trail: decisions made in the Console / workflow (step 12)
SELECT claim_id, decision, reviewer, source, reviewed_at
FROM harmonycatalog.healthcare.fraud_case_reviews
ORDER BY reviewed_at DESC;

-- 6. Iceberg history: every change to the claims table is a snapshot (step 12, "versioned and auditable")
SELECT committed_at, operation, snapshot_id
FROM harmonycatalog.healthcare."silver_claims$snapshots"
ORDER BY committed_at DESC
LIMIT 5;
