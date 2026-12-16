"""Cloudera AI job: answer a set of analytical questions with text-to-SQL and log the SQL + results.

Questions come from $HC_QUESTIONS (separated by '||') or the defaults below. Results are printed and the run log is
uploaded to the CDE files resource hc_fraud_pipeline/cai_logs/hc-fraud-ask-data.log (CAI job logs are not
readable through the API on this platform).
"""
import io
import os
import sys
import traceback

try:
    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
except NameError:  # CAI runs job scripts in a kernel without __file__; cwd is the project root
    ROOT = os.environ.get("HC_PROJECT_ROOT", os.getcwd())
sys.path[:0] = [os.path.join(ROOT, "cai"), os.path.join(ROOT, "dags")]

DEFAULT_QUESTIONS = [
    "How many flagged claims and total flagged amount are there for each fraud type?",
    "Total flagged amount per state, highest first",
    "How many open HIGH risk cases does each specialty have?",
    "Which 5 providers have the most flagged claims, with their specialty?",
    "What share of all claims is flagged for each specialty?",
]


class Tee(io.TextIOBase):
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)
        return len(s)

    def flush(self):
        for st in self.streams:
            st.flush()


buf = io.StringIO()
sys.stdout, sys.stderr = Tee(sys.__stdout__, buf), Tee(sys.__stderr__, buf)
code, answered = 0, 0
questions = [q.strip() for q in os.environ.get("HC_QUESTIONS", "").split("||") if q.strip()] or DEFAULT_QUESTIONS
try:
    import bootstrap
    from ask_data import ask
    spark = bootstrap.get_spark()
    for q in questions:
        r = ask(spark, q)
        ok = r["df"] is not None
        answered += ok
        print(f"\n[ask] {q}\n[sql] {r['sql']}\n[{'ok' if ok else 'error'}] attempts={r['attempts']} "
              f"{r['latency_ms']} ms tokens={r['tokens']}")
        print(r["df"].head(15).to_string(index=False) if ok else r["error"])
    print(f"\n[check] {'OK ' if answered == len(questions) else 'WARN'} answered {answered}/{len(questions)} questions")
except BaseException:  # noqa: BLE001
    traceback.print_exc()
    code = 1
finally:
    try:
        from hc_fraud_local import cde_api
        res = cde_api.find("resources", "hc_fraud_pipeline")
        cde_api.call("PUT", f"/resources/{res['id']}/cai_logs/hc-fraud-ask-data.log", data=buf.getvalue().encode(),
                     headers={"Content-Type": "application/octet-stream"})
    except Exception as e:  # noqa: BLE001
        print(f"[job] log upload failed: {e}", file=sys.__stdout__)
if code:  # SystemExit(0) inside the CAI kernel is reported as a failure: only raise on a real error
    raise SystemExit(code)
