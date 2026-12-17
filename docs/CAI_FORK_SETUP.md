# Set up the whole demo from a Git fork in Cloudera AI

Everything runs from one CAI project created from this repository: CDE jobs, data, Mistral agents and the workflow
worker. No laptop is needed, except a browser to view the Console, which runs wherever Python 3.14 is available.

## 1. Fork and create the project

1. Fork `https://github.com/mandeep-pitta/healthcare-fraud-awc-mistral` on GitHub (or use it directly).
2. CAI workbench → **New Project** → **Git**, with the fork's HTTPS URL. Runtime: **Python 3.14** (PBJ Workbench or
   JupyterLab). It must match the CDE Spark runtime's Python for the Python UDFs.

## 2. Project environment variables

**Project Settings → Advanced → Environment Variables.**

| Variable | Required | goes02 value / where to find it |
|---|---|---|
| `CDE_DE_ENDPOINT` | ✅ | `https://cde-jobs-c006-goes02-cde-c-e84168.goes02-cde.demos.cloudera-labs.com`: the **bare** CDE jobs host, with no `/cde-compute/...` and no `/api/v1` |
| `CDE_AWC_ENDPOINT` | ✅ | `https://console.goes02-aws-awc-proj.demos.cloudera-labs.com` |
| `CDE_AWC_CLIENT_ID` | ✅ secret | Anywhere Cloud access key ID (Console → access keys) |
| `CDE_AWC_CLIENT_SECRET` | ✅ secret | Anywhere Cloud access key secret |
| `MISTRAL_API_KEY` | ✅ secret | Mistral platform API key (Mistral console → API keys) |
| `MISTRAL_API_URL` | | `https://api.goes02-mistral-cluster.demos.cloudera-labs.com` (default) |
| `MISTRAL_MODEL` | | `mistral-medium-latest` (default) |
| `MISTRAL_CONNECTOR` | | `goes02_aws_cle`, the Mistral workspace's CLE MCP connector (default) |
| `SQL_LLM_URL` / `SQL_LLM_MODEL` / `SQL_LLM_API_KEY` | | Text-to-SQL on CAI Inference: `…/endpoints/llama-3-sqlcoder-8b/openai/v1` · `defog/llama-3-sqlcoder-8b` · token |
| `HC_CDE_COMPUTE` | | `goes02-cde-cde-compute` (default) |
| `HC_SPARK_CATALOG` / `HC_CATALOG_WAREHOUSE` | | `harmony_catalog` / `harmonycatalog` (defaults) |
| `HC_WF_DEPLOYMENT` | | `hc-fraud-cai` (default): the Mistral Workflows deployment name of the worker |
| `CAI_API_KEY` | recommended | A CAI user API key (User Settings → API Keys). The setup tries it first; the session-injected key can be rejected by the Knox gateway on some workbenches |

## 3. Run the setup once

Open a **session** (Python 3.14) in the project and, in its terminal:

```bash
python cai/setup_project.py              # about 5 minutes when the data already exists
python cai/setup_project.py --load-data  # first time in a new environment: also loads the 10k claims (about 10 minutes)
```

It is idempotent: re-run it after pulling new code. It does the following:

1. **CDE:** creates the files resource `hc_fraud_pipeline` and 8 Spark jobs, including `hc_fraud_reset`.
2. **Data:** loads the 10k claims, then runs silver, gold and the fraud rules (`hc_fraud_load` + `hc_fraud_full`),
   if missing.
3. **Mistral explanations:** Spark scores each claim, Mistral writes the text; only new or changed claims are sent. Then it saves them as the baseline that the reset job restores.
4. **Mistral Studio:** six agents with the CLE connector and handoffs.
5. **CAI jobs in this project:** `hc-fraud-workflow-worker`, `hc-fraud-llm-analysis`, `hc-fraud-ask-data`.
6. **Starts the workflow worker** (a 12-hour job) unless one is already active on the deployment.

A copy of the log is kept in the CDE files resource as `hc_fraud_pipeline/cai_logs/hc-fraud-setup.log`.

## 4. Check, then demo

```bash
python demo/demo.py preflight    # 🟢 GO (the "Console" line is informational inside CAI)
```

Then follow [DEMO_RUNBOOK.md](DEMO_RUNBOOK.md). Start the Console where you have a browser:
`python demo/demo.py up` → http://127.0.0.1:8501. On a workbench that supports CAI Applications, `cai/app/launch.py`
is the application script.

## Updating

- **New code:** in a session terminal, `git pull`, then `python cai/setup_project.py`.
- **After changing worker code:** stop the old worker run in the CAI Jobs page (or `python cai/deploy_cai.py
  stop-worker` from a laptop), then re-run the setup, which starts a new one.

## Notes

- **One worker per deployment name.** If another project's worker already runs on `hc-fraud-cai`, the setup does not
  start a second one. Stop the old one, or give this project its own `HC_WF_DEPLOYMENT`.
- **CAI quirks handled by the code:**
  - job kernels have no `__file__`
  - `SystemExit(0)` counts as a failure
  - the runtime forces `pip --user`
  - job kernels already run an asyncio loop
  - job logs are not readable through the API
  - empty files cannot be uploaded
