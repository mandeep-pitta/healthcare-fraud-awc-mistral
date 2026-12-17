"""Cloudera AI job: host the Mistral Workflows worker (so no laptop has to stay on).

Runs `mistral_workflows/run.py worker` inside a long-running CAI job. Credentials come from the CAI project environment
(CDE_* for CDE, MISTRAL_API_KEY for the Mistral platform), set by cai/deploy_cai.py. The worker registers under the
deployment name $HC_WF_DEPLOYMENT (default hc-fraud-cai); the Console / CLI must start runs on the same deployment.

CAI job pods cannot persist files and job logs are not readable via the API, so the log is uploaded every minute to
the CDE files resource hc_fraud_pipeline/cai_logs/hc-fraud-worker.log.
"""
import io
import os
import subprocess
import sys
import threading
import time
import traceback

try:
    ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
except NameError:  # CAI runs job scripts in a kernel without __file__; cwd is the project root
    ROOT = os.environ.get("HC_PROJECT_ROOT", os.getcwd())
sys.path[:0] = [ROOT, os.path.join(ROOT, "cai"), os.path.join(ROOT, "dags"), os.path.join(ROOT, "cde_jobs")]
os.environ.setdefault("HC_WF_DEPLOYMENT", "hc-fraud-cai")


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


def ship_logs(final=False):
    try:
        from hc_fraud_local import cde_api
        res = cde_api.find("resources", "hc_fraud_pipeline")
        cde_api.call("PUT", f"/resources/{res['id']}/cai_logs/hc-fraud-worker.log",
                     data=buf.getvalue()[-500_000:].encode(), headers={"Content-Type": "application/octet-stream"})
    except Exception as e:  # noqa: BLE001
        if final:
            print(f"[worker-job] log upload failed: {e}", file=sys.__stdout__)


def shipper():
    while True:
        time.sleep(60)
        ship_logs()


code = 0
try:
    print(f"[worker-job] python {sys.version.split()[0]} root={ROOT} deployment={os.environ['HC_WF_DEPLOYMENT']}")
    import bootstrap
    bootstrap.write_cde_config()
    bootstrap.install_clients()                      # cdeconnect + pyspark_client (downloaded from CDE if needed)
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (bootstrap.PYLIB, os.environ.get("PYTHONPATH", "")) if p)
    try:
        import mistralai.workflows  # noqa: F401
    except ImportError:
        print("[worker-job] installing mistralai-workflows into scratch")
        r = subprocess.run([sys.executable, "-m", "pip", "install", "--disable-pip-version-check", "--upgrade",
                            "--no-warn-script-location", "--target", bootstrap.PYLIB, "mistralai-workflows==4.2.1"],
                           capture_output=True, text=True, env={**os.environ, "PIP_USER": "0"})  # CAI forces --user
        if r.returncode:
            print("[worker-job] pip failed:\n" + (r.stdout[-3000:] + r.stderr[-3000:]))
            raise RuntimeError("could not install mistralai-workflows")
        import importlib
        if bootstrap.PYLIB not in sys.path:
            sys.path.insert(0, bootstrap.PYLIB)
        # a pre-imported 'mistralai' namespace (if any) must pick up the new location too
        for m in [m for m in sys.modules if m == "mistralai" or m.startswith("mistralai.")]:
            del sys.modules[m]
        importlib.invalidate_caches()
        import mistralai.workflows  # noqa: F401,F811
        print("[worker-job] mistralai-workflows ready")
    threading.Thread(target=shipper, daemon=True).start()
    # The CAI job runs inside a Jupyter kernel whose asyncio loop is already running, so the worker (asyncio.run)
    # must run in its own Python process; its output is streamed into this job's log.
    script = os.path.join(ROOT, "mistral_workflows", "run.py")
    proc = subprocess.Popen([sys.executable, "-u", script, "worker"], cwd=ROOT, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, env={**os.environ, "PYTHONUNBUFFERED": "1"})
    for line in proc.stdout:                         # blocks while the worker runs
        print(line, end="")
    code = proc.wait()
    print(f"[worker-job] worker process exited with {code}")
except SystemExit as e:
    code = e.code if isinstance(e.code, int) else (0 if e.code is None else 1)
except BaseException:  # noqa: BLE001
    traceback.print_exc()
    code = 1
finally:
    ship_logs(final=True)
if code:  # SystemExit(0) inside the CAI kernel is reported as a failure: only raise on a real error
    raise SystemExit(code)
