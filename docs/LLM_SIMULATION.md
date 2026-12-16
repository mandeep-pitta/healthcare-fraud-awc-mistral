# Simulating (or calling) an LLM from a CDE Spark job

This guide explains how `cde_jobs/hc_fraud_llm.py` adds an "LLM analysis" step to the healthcare fraud pipeline. It
runs as an ordinary CDE Spark job and writes Iceberg table `healthcare.fraud_llm_analysis`. There are two modes:

| Mode | What answers the prompt | Needs | Use it for |
|---|---|---|---|
| `mock` (default) | A deterministic simulated model running inside the Spark UDF | Nothing (no network, no key) | Demos, CI, building the pipeline before a model exists |
| `endpoint` | Any OpenAI-compatible `/v1/chat/completions` endpoint, such as Cloudera AI Inference | URL, model id, API key | Real generated explanations |

Both modes use the same prompt, output schema, table and incremental logic. Switching from simulated to real is
therefore a change of job arguments, not of code.

## 1. How the job works

```
gold_fraud_detection ──► 1. evidence ──► 2. prompt ──► 3. LLM UDF (per claim, N in parallel) ──► 4. MERGE ──► fraud_llm_analysis
 + silver_patients        Spark SQL       versioned      mock: simulated model                    Iceberg v3
 + ref_dx_proc_rules      windows/joins   + SHA-256      endpoint: HTTP /chat/completions
```

1. **Evidence (Spark).** For every flagged claim, Spark computes the facts an investigator would cite:
   - days between the patient's date of death and the claim date
   - the number of identical submissions
   - the billed amount compared with the peer average for the same procedure
   - the provider's flagged and total claims
   - the rule rationale from `ref_dx_proc_rules`

   This is the key design choice: **Spark does the facts and the model does the wording.** The model is never asked
   to work anything out from raw tables.
2. **Prompt.** A fixed system prompt plus a user prompt holding the evidence as JSON. `prompt_hash` is a SHA-256 of
   the prompt version, model, system prompt and user prompt.
3. **LLM call.** This is a Python UDF that runs on the executors, one call per claim.
   - `--parallelism N` repartitions the input, which caps concurrency at N calls. That is your rate limit.
   - Each call is retried up to `--max-retries` times, with backoff in endpoint mode.
   - The UDF extracts the JSON object from the response, tolerating prose around it.
   - A call that still fails becomes `status = 'error'` instead of failing the whole job.
4. **Write.** Rows are MERGEd into `fraud_llm_analysis` by `claim_id`.
   - Claims whose `prompt_hash` is unchanged and already `ok` are **skipped**, so reruns don't pay twice.
   - Rows for claims that are no longer flagged are deleted.
   - Use `--full-refresh` to reprocess everything.

### Output columns

| Column | Meaning |
|---|---|
| `risk_score`, `risk_level` | 0–1 score and HIGH / MEDIUM / LOW |
| `recommended_action` | Deny and refer to the Special Investigations Unit (SIU) / pend for medical records / pay and monitor |
| `confidence`, `explanation` | Model confidence and the 2–3 sentence narrative |
| `evidence_json`, `prompt`, `prompt_hash`, `prompt_version` | Full lineage of what the model was shown |
| `model_name`, `mode`, `status`, `attempts`, `error` | Observability |
| `prompt_tokens`, `completion_tokens`, `latency_ms` | Usage; the job prints a cost estimate (`--cost-per-1k-tokens`) |

## 2. What the mock model does

The mock is a small rules-plus-templates "model". It returns the same JSON contract a real LLM would:

- **Deterministic.** Randomness is seeded from `claim_id` and the prompt version, so reruns give the same answer and
  demo numbers are stable.
- **Grounded.** Every sentence is built from evidence fields: days after death, copy counts, peer ratio and rule
  rationale. A Phantom Billing claim *without* a date of death gets an honest "SIU-confirmed, needs record
  verification" explanation, instead of a false "after date of death" claim.
- **Scored.** The base risk depends on the fraud type and evidence strength. Corroboration (`RULE+LABEL`) and a
  provider with 25% or more flagged claims each add to the score, plus a small jitter.
- **Realistic behaviour.** `--fail-rate` (default 0.05) injects simulated HTTP 429 errors to exercise the retry path.
  `--latency-ms` adds per-call latency to model throughput. Token counts are estimated at about 4 characters per token.

Edit `simulate()` in the script to change the wording, thresholds or actions.

## 3. Run it

```bash
# CDE job (created by cde_deploy.py)
python cde_jobs/cde_deploy.py run hc_fraud_llm

# Over a Spark Connect session (Python 3.14 client env to match the cluster)
python cde_jobs/hc_fraud_llm.py --mode mock --connect mpitta-spark-session

# Throughput / resilience demo: 20% failures, 200 ms per call, 16 concurrent "calls"
python cde_jobs/hc_fraud_llm.py --mode mock --fail-rate 0.2 --latency-ms 200 --parallelism 16 --full-refresh
```

Check the results from Trino or Hue:

```sql
SELECT risk_level, recommended_action, count(*) AS claims, round(avg(risk_score), 3) AS avg_risk
FROM harmonycatalog.healthcare.fraud_llm_analysis
GROUP BY 1, 2 ORDER BY 1;

SELECT claim_id, fraud_type, risk_score, explanation
FROM harmonycatalog.healthcare.fraud_llm_analysis
ORDER BY risk_score DESC LIMIT 10;
```

## 4. Switch to a real model

1. Deploy or choose a model with an OpenAI-compatible API, for example in Cloudera AI Inference. Note its
   `.../v1/chat/completions` URL and the model id.
2. Change the `hc_fraud_llm` job arguments. A low parallelism respects the endpoint's rate limits.
   ```
   --mode endpoint --endpoint-url https://<host>/.../v1/chat/completions --model <model-id> --parallelism 4
   ```
3. Give the executors the key as **job configuration**, never in arguments or code:
   ```
   spark.executorEnv.LLM_API_KEY = <token>
   ```
4. Run a small slice first with `--limit 20`, check `status`, `explanation` and token usage, then run the rest. Only
   new or changed prompts are sent on later runs.

The executors need network access to the endpoint. A private CA must be trusted by the job image.

## 5. Design notes

- **Why a row-level UDF and not `mapInPandas`?** It needs no pandas or pyarrow on the executors. Concurrency is
  controlled simply by partitions, and each failure stays isolated to one row. For very large volumes, batching
  several claims per request with `mapInPandas` is the next optimisation.
- **Why compute the evidence in Spark?** It's cheaper, testable and auditable. The model only phrases facts that are
  stored next to its answer, which makes hallucinations easy to spot.
- **Why skip by `prompt_hash`?** An LLM call is the expensive part. Bumping `PROMPT_VERSION` or changing the model
  reprocesses everything automatically; otherwise only new or changed claims are sent.
- **Spark 4.1 caveat.** A `MERGE INTO` whose source is a temp view built on another Iceberg table fails to plan
  ("No plan for TableReference"). The job writes the source to a `stg_*` table first.
