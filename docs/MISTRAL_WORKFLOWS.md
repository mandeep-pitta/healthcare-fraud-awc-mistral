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

### 4. Run the worker (keep it running; it executes the activities)

```bash
caffeinate -i python mistral_workflows/run.py worker     # macOS: keep the laptop awake
```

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

- **The end-to-end workflow has not completed a full run yet.**
  - v1: ingest completed in 99 s. The explain step re-analysed hundreds of existing claims, because the provider
    counts in their evidence changed, and the run was cancelled. Fixed: the workflow now explains only the new batch
    (`--min-claim-id`).
  - v2 first run: the ingest step is waiting for CDE capacity. The `hc_fraud_incremental` job sat in `STARTING`
    for more than 13 minutes on the shared compute.
- **Tested parts:**
  - CDE jobs, all checks passing
  - the hybrid Mistral explanations, 1,604/1,604
  - each agent individually, including the CLE connector and Mistral function calling
  - workflow and child registration, and the live `state` query
- **CDE session names stay reserved after cancel or expiry.** The bootstrap therefore creates
  `hc-fraud-cai-<timestamp>` sessions and finds them by prefix.
- **The worker runs on a laptop.** If it stops, runs wait. Studio still shows the workflow.
- **Every run adds test claims** (`new_claims`). Reset as in step 6.
