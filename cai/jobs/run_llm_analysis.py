"""Cloudera AI job entry point for the fraud LLM analysis.

Installs the CDE Spark Connect client (it is not in the CAI runtime), then runs cde_jobs/hc_fraud_llm.py as __main__
(so its Python UDF is shipped by value to the CDE executors). Job arguments pass through (default
"--mode mock --connect cai").

CAI job pods on this platform cannot persist files to the project, and job logs are not readable through the API,
so the run log is also uploaded to the CDE files resource:  hc_fraud_pipeline/cai_logs/hc-fraud-llm-analysis.log
"""
import io
import os
import runpy
import shlex
import sys
import traceback

try:
    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
except NameError:  # CAI PBJ Workbench runs job scripts in a kernel: no __file__, cwd is the project root
    ROOT = os.environ.get("HC_PROJECT_ROOT", os.getcwd())
sys.path.insert(0, os.path.join(ROOT, "cai"))
sys.path.insert(0, os.path.join(ROOT, "dags"))
LOG_NAME = os.environ.get("HC_LOG_NAME", "hc-fraud-llm-analysis")
LOG_RESOURCE = os.environ.get("HC_LOG_RESOURCE", "hc_fraud_pipeline")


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


def upload_log():
    try:
        from hc_fraud_local import cde_api
        res = cde_api.find("resources", LOG_RESOURCE)
        cde_api.call("PUT", f"/resources/{res['id']}/cai_logs/{LOG_NAME}.log", data=buf.getvalue().encode(),
                     headers={"Content-Type": "application/octet-stream"})
        print(f"[job] log uploaded to CDE resource {LOG_RESOURCE}/cai_logs/{LOG_NAME}.log", file=sys.__stdout__)
    except Exception as e:  # noqa: BLE001
        print(f"[job] log upload failed: {e}", file=sys.__stdout__)


code = 0
try:
    import bootstrap
    print(f"[job] python {sys.version.split()[0]}  root={ROOT}  cwd={os.getcwd()}  home={os.environ.get('HOME')}")
    bootstrap.install_clients()
    # job "arguments" arrive in sys.argv; inside a kernel sys.argv may hold kernel flags instead, so only
    # accept them when they look like ours, else use $HC_LLM_ARGS
    args = sys.argv[1:] if any(a.startswith("--mode") for a in sys.argv[1:]) else \
        shlex.split(os.environ.get("HC_LLM_ARGS", "--mode mock --connect cai"))
    print(f"[job] args {args}")
    script = os.path.join(ROOT, "cde_jobs", "hc_fraud_llm.py")
    sys.argv = [script, *args]
    runpy.run_path(script, run_name="__main__")
    print("[job] finished OK")
except SystemExit as e:
    code = e.code if isinstance(e.code, int) else (0 if e.code is None else 1)
    print(f"[job] exit {code}")
except BaseException:  # noqa: BLE001
    traceback.print_exc()
    code = 1
finally:
    upload_log()
if code:  # inside the CAI kernel, SystemExit(0) is reported as a failure: only raise on a real error
    raise SystemExit(code)
