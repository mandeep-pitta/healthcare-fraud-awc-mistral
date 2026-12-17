# Mistral Studio agents and workflows: SIU command center

Five Mistral Studio agents and two Mistral Workflows orchestrate the healthcare fraud pipeline, from new claims to an
approved SIU referral and an executive brief.

## What is in Studio

| Agent | Tools | Role |
|---|---|---|
| **HC Fraud - Triage Lead** | `goes02_aws_cle` connector (read-only) | Pre-payment queue: deny/refer, pend, pay; which providers to investigate |
| **HC Fraud - Provider Investigator** | connector (read-only) | Case on one provider: flag rate versus specialty peers, billing pattern, fraud mix |
| **HC Fraud - SIU Referral Writer** | none | Writes the referral memo from facts only; revises it when compliance finds issues |
| **HC Fraud - Compliance Reviewer** | connector (read-only) | Verifies every number in the memo against the facts and the lakehouse; returns PASS / ISSUES |
| **HC Fraud - Executive Briefer** | none | One-page leadership brief from the run results |
| Healthcare Fraud Investigator | connector (read-only) | General-purpose investigator (Console chat) |

Handoffs: Triage Lead → Provider Investigator → SIU Referral Writer → Compliance Reviewer. You can therefore run the
team interactively from Studio's chat.

| Workflow | Steps |
|---|---|
| `hc-fraud-prepayment-investigation` (parent) | ingest (CDE job `hc_fraud_incremental`) → score + explain (Spark + Mistral, new batch only) → triage → **one child workflow per top provider, in parallel** → **human approval gate** (signal `review`; NEEDS_INFO on timeout) → record decisions (Iceberg) → executive brief. Live progress comes from query `state`. |
| `hc-fraud-provider-case` (child) | investigate → draft referral → compliance check ⟲ revise (at most `max_revisions`, default 2) |

Workflow code only orchestrates and is deterministic. All I/O happens in activities (`mistral_workflows/steps.py`):
CDE jobs API, CDE Spark Connect, the Mistral agents and Iceberg writes.

## Setup

### 1. Python environment (3.14, the same minor version as the CDE Spark runtime)

```bash
uv venv --seed --python 3.14 .venv && source .venv/bin/activate
pip install <pyspark_client.tar.gz> <cdeconnect-*.tar.gz>   # from CDE > Sessions > Connect tab
pip install "mistralai-workflows==4.2.1" streamlit requests  # official Mistral AI package
```

> Do **not** run `uvx mistralai-workflows-cli` from the console snippet: that package name is not on the public
> PyPI, so whoever registers it later would run code with your key.

### 2. Credentials (files are mode 600; never commit them)

| File | Contents |
|---|---|
| `~/.cde/config.yaml` | `credentials-file`, `de-endpoint` (bare jobs host), `awc-endpoint` |
| `~/.cde/credentials` | `[default] awc_client_id / awc_client_secret` (Anywhere Cloud access key) |
| `~/.mistral/api_key` | Mistral platform API key (goes02) |
| `~/.cai/inference_token` | Cloudera AI Inference token, for the SQLCoder text-to-SQL tool (optional) |

### 3. Deploy the Studio agents (idempotent: updates in place, wires the handoffs)

```bash
python cai/mistral_agent.py deploy
```

### 4. Run the worker (it executes the activities)

**Hosted in Cloudera AI (recommended; nothing runs on the laptop):**
```bash
python cai/deploy_cai.py deploy         # uploads code; project env holds the CDE + Mistral keys
python cai/deploy_cai.py start-worker   # CAI job hc-fraud-workflow-worker, deployment hc-fraud-cai, 12 h per run
python cai/deploy_cai.py worker-log     # its log (shipped to the CDE resource every minute)
python cai/deploy_cai.py stop-worker    # stop it (e.g. before redeploying code)
```
CAI-specific handling in `cai/jobs/run_worker.py`:
- `PIP_USER=0`, because the runtime forces `--user`
- the scratch dir is added to `sys.path` and `PYTHONPATH`
- the worker runs in its own process, because the job kernel already has an asyncio loop

**On a laptop (development):** `HC_LOCAL_WORKER=1 python demo/demo.py up`, or
`python mistral_workflows/run.py worker` with `HC_WF_DEPLOYMENT=hc-fraud-mpitta`.

**Mistral managed deployment:** `deploy/Dockerfile.worker` is ready (the platform injects `SERVER_URL`,
`DEPLOYMENT_NAME` and a service-account token). It needs Studio workspace secrets for the CDE and Mistral keys, which
the current plan does not allow.

The worker pins `SERVER_URL` to the goes02 platform. The SDK default is the public `https://api.mistral.ai`.
Deployment name: `hc-fraud-mpitta` (`HC_WF_DEPLOYMENT`).

### 5. Start a run

- **Fraud Case Console:** `streamlit run cai/app/app.py`, then the **🔁 Agent workflow** tab: set the number of new
  claims and providers, click **▶ Run workflow**, then approve or reject each case when the run pauses.
- **CLI:** `python mistral_workflows/run.py start 200`
- **Studio:** Workflows → `hc-fraud-prepayment-investigation` → Run, with input
  `{"new_claims": 200, "investigate_top": 3, "approval_timeout_minutes": 30}`

Human decisions can also be sent from code:

```python
from mistral_workflows import client
client.send_review(execution_id, "C10123", "REFERRED_SIU", note="approved", reviewer="me")
```

### 6. Reset the demo data afterwards

```bash
python cde_jobs/cde_deploy.py run hc_fraud_full     # silver/gold back to the 10k baseline
python cde_jobs/hc_fraud_llm.py --connect cai --mode endpoint --hybrid --model mistral-medium-latest \
  --endpoint-url https://api.goes02-mistral-cluster.demos.cloudera-labs.com/v1/chat/completions \
  --api-key-file ~/.mistral/api_key            # removes the test claims' rows, refreshes changed ones
```

## Status and known issues (as of 2026-12-17)

**Latest: full rehearsal on the CAI-hosted worker, about 04:20 UTC.** 149 s end to end: ingest 32 s, explain 49 s,
triage 17 s, 3 parallel cases 32 s. All three cases passed compliance in the first round, and the brief separates
payment holds from SIU referrals. Ingest now runs over the shared Spark Connect session (no competing CDE batch job),
and the worker reconnects automatically if its session was cancelled.


**First complete end-to-end run: 2026-12-17 02:36 to 03:00 UTC.** About 6 minutes of machine time plus the
human approval wait.

| Step | Result |
|---|---|
| Ingest (CDE `hc_fraud_incremental`) | 200 new claims, 95 s |
| Score + explain (new batch only) | 105 s |
| Triage (Triage Lead) | 53 flagged, $26,343 held back, top 3 providers PR143 / PR049 / PR160, 23 s |
| 3 parallel child workflows | investigate → draft → compliance ⟲ revise (3 rounds each) |
| Human approval (Console buttons → signal `review`) | 3 × REFERRED_SIU by the investigator |
| Record | `fraud_case_reviews` (3 rows, reviewer = the person who clicked) and `fraud_workflow_runs` (3 rows) |
| Executive brief (Executive Briefer) | generated |

Fixed on the way:
- **CDE batch jobs stuck in STARTING while a large Spark Connect session ran.** The node capacity of the shared
  compute ran out. The ingest step no longer opens Spark, and sessions are capped at 2 × 2 cores.
- **Compliance Reviewer and Writer oscillating** (all three cases ISSUES × 3). They used different definitions for
  the peer average and the specialty flag rate, and flagged rounding. Fixed with a shared **metrics contract**
  (`METRICS` in `cai/mistral_agent.py`): the facts are the source of truth, a rounding tolerance with examples, and
  issues tagged material or minor, where only material ones fail. Re-tested on the same memos: PR049 now PASS,
  PR160 two real issues only.
- **Console lost its Spark connection after a session was cancelled** (`UNIMPLEMENTED`), which broke the page and
  the approval buttons. The Console now reconnects on any Spark Connect error, and the KPI header fails safely.
- **CDE keeps session names reserved after cancel or expiry.** The bootstrap uses `hc-fraud-cai-<timestamp>`.
- **v1:** the explain step re-analysed hundreds of old claims. It now handles only the new batch (`--min-claim-id`).

Still to improve:
- **The executive brief blurs the triage queue with the referrals.** It said "40 HIGH claims → SIU" and listed
  investigations as pending after they had finished. Give the Briefer separate `queue` and `referrals` fields.
- **The first full run used the old Reviewer.** The next run will show the metrics contract in action.
- **The worker runs on a laptop.** Every run adds test claims, so reset as in step 6.
