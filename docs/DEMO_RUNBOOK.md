# Demo runbook

The demo is described in three documents. Use them in this order:

| When | Document |
|---|---|
| Once per environment | [PREWORK.md](PREWORK.md): access, loading the 10k CSV files, checks |
| Demo day: start-up, fixes, shutdown | [DEMO_DAY_CHECKLIST.md](DEMO_DAY_CHECKLIST.md) |
| During the demo: what to click and say | [DEMO_TALK_TRACK.md](DEMO_TALK_TRACK.md) (13 steps, about 16 min; 12 min short version) |
| Reset or rebuild the data | [RESET_AND_RUN.md](RESET_AND_RUN.md): `demo.py reset`, or the CDE job `hc_fraud_reset` |

## Commands

```bash
python demo/demo.py up          # fresh Console → http://127.0.0.1:8501
python demo/demo.py preflight   # GO / NO-GO checklist
python demo/demo.py reset       # baseline in ~2 min (CDE job hc_fraud_reset; restarts a running Console)
python demo/demo.py rehearse    # full workflow run with automatic approvals
python demo/demo.py down        # stop the Console, cancel the Spark session
```

The workflow worker runs as the CAI job `hc-fraud-workflow-worker`. Start and stop it in CAI → Jobs.

## Proof points to quote

| What | Measured |
|---|---|
| Rules on 10k claims | 1,604 flagged, $2,339,746 |
| Mistral explanations | 1,604/1,604 ok |
| Workflow, end to end | About 3 minutes of machine time plus the human decision; 3 investigations in parallel |
| Compliance after the metrics contract | PASS in the first round on most cases; the writer fixes any material issue (up to 2 rounds) |
| Demo reset | About 2 minutes, one Spark job, no LLM calls |
| Worker hosting | Cloudera AI job; the laptop only runs the Console |
| Everything the agents do | Read-only SQL through the CLE connector; writes only via the human approval step |
