"""Bootstrap for Cloudera AI (CAI) workloads that work on the healthcare Iceberg tables through CDE Spark Connect.

get_spark() does, idempotently:
  1. installs the CDE Spark Connect client (vendor/*.tar.gz in the project) if it is not importable
  2. writes ~/.cde/config.yaml + ~/.cde/credentials from environment variables (no secrets in project files)
  3. finds a RUNNING CDE Spark Connect session named $HC_SPARK_SESSION, or creates one and waits for it
  4. returns a SparkSession connected to it (by session id)

Environment (set as CAI project environment variables):
  CDE_DE_ENDPOINT, CDE_AWC_ENDPOINT, CDE_AWC_CLIENT_ID, CDE_AWC_CLIENT_SECRET    required
  HC_SPARK_SESSION (hc-fraud-cai)  HC_CDE_COMPUTE (goes02-cde-cde-compute)  HC_SESSION_TTL (4h0m0s)  HC_VENDOR_DIR
Locally, an existing ~/.cde/config.yaml + ~/.cde/credentials are used as they are.
"""
import glob
import importlib
import importlib.util
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "dags"))          # hc_fraud_local.cde_api (requests-only CDE API client)

SESSION = os.environ.get("HC_SPARK_SESSION", "hc-fraud-cai")
COMPUTE = os.environ.get("HC_CDE_COMPUTE", "goes02-cde-cde-compute")
TTL = os.environ.get("HC_SESSION_TTL", "4h0m0s")
VENDOR = os.environ.get("HC_VENDOR_DIR") or os.path.join(ROOT, "vendor")
CATALOG_CONF = {f"spark.sql.catalog.{os.environ.get('HC_SPARK_CATALOG', 'harmony_catalog')}.warehouse":
                os.environ.get("HC_CATALOG_WAREHOUSE", "harmonycatalog")}
# CAI job pods may not be able to write to the project folder or $HOME: keep everything we create under /tmp
SCRATCH = os.environ.get("HC_SCRATCH", os.path.join(tempfile.gettempdir(), "hc_fraud"))
PYLIB = os.path.join(SCRATCH, "pylib")


def log(msg):
    print(f"[bootstrap] {msg}", flush=True)


def install_clients(extra=()):
    """Make `cde` + `pyspark.sql.connect` (and optional extra requirements) importable; installs into SCRATCH."""
    if os.path.isdir(PYLIB) and PYLIB not in sys.path:
        sys.path.insert(0, PYLIB)
    try:
        import cde  # noqa: F401
        import pyspark.sql.connect  # noqa: F401
        missing = [r for r in extra if importlib.util.find_spec(r.split(">")[0].split("=")[0].strip()) is None]
        if not missing:
            return
        pkgs = list(missing)
    except ImportError:
        pkgs = sorted(glob.glob(os.path.join(VENDOR, "pyspark_client*.tar.gz"))) + \
            sorted(glob.glob(os.path.join(VENDOR, "cdeconnect*.tar.gz")))
        if len(pkgs) < 2:
            pkgs = download_clients()   # e.g. the managed worker container: fetch them from the CDE engine
        pkgs += list(extra)
    log(f"installing {[os.path.basename(p) for p in pkgs]} into {PYLIB}")
    os.makedirs(PYLIB, exist_ok=True)
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check",
                           "--no-warn-script-location", "--target", PYLIB, *pkgs],
                          env={**os.environ, "PIP_USER": "0"})   # some CAI runtimes set pip user=true globally
    if PYLIB not in sys.path:
        sys.path.insert(0, PYLIB)
    importlib.invalidate_caches()


def download_clients():
    """Download pyspark_client + cdeconnect from the CDE engine's downloads endpoint (needs the CDE access key)."""
    from hc_fraud_local import cde_api
    import requests
    base = f"{cde_api.settings()['de_endpoint']}/cde-compute/{COMPUTE}/downloads/cde/latest/"
    hdr = {"Authorization": f"Bearer {cde_api.token()}"}
    listing = requests.get(base, headers=hdr, timeout=60).json()
    names = [f["name"] for f in listing if f["name"].endswith(".tar.gz")
             and (f["name"].startswith("pyspark_client") or f["name"].startswith("cdeconnect"))]
    out = os.path.join(SCRATCH, "vendor")
    os.makedirs(out, exist_ok=True)
    paths = []
    for n in sorted(names, key=lambda x: 0 if x.startswith("pyspark") else 1):
        path = os.path.join(out, n)
        if not os.path.exists(path):
            r = requests.get(base + n, headers=hdr, timeout=300)
            r.raise_for_status()
            open(path, "wb").write(r.content)
        paths.append(path)
    if len(paths) < 2:
        raise RuntimeError(f"client tarballs not found at {base}")
    log(f"downloaded {[os.path.basename(x) for x in paths]} from the CDE engine")
    return paths


def write_cde_config():
    """Create CDE client config from CDE_* env vars when they are set (CAI); use ~/.cde as-is otherwise (laptop)."""
    need = ["CDE_DE_ENDPOINT", "CDE_AWC_ENDPOINT", "CDE_AWC_CLIENT_ID", "CDE_AWC_CLIENT_SECRET"]
    if not all(os.environ.get(k) for k in need):
        if os.path.exists(os.path.expanduser("~/.cde/config.yaml")):
            return
        raise RuntimeError(f"set {need} as CAI project environment variables")
    d = os.path.join(SCRATCH, "cde")
    os.makedirs(d, mode=0o700, exist_ok=True)
    os.environ["CDE_CONFIG"] = os.path.join(d, "config.yaml")
    creds = os.path.join(d, "credentials")
    with open(creds, "w") as f:
        f.write(f"[default]\nawc_client_id = {os.environ['CDE_AWC_CLIENT_ID']}\n"
                f"awc_client_secret = {os.environ['CDE_AWC_CLIENT_SECRET']}\n")
    os.chmod(creds, 0o600)
    with open(os.path.join(d, "config.yaml"), "w") as f:
        f.write(f"credentials-file: {creds}\nde-endpoint: {os.environ['CDE_DE_ENDPOINT'].rstrip('/')}\n"
                f"awc-endpoint: {os.environ['CDE_AWC_ENDPOINT'].rstrip('/')}\n")


def ensure_session(timeout=900):
    """Return the id of a RUNNING Spark Connect session named SESSION or SESSION-<suffix>, creating one if needed.

    CDE keeps a name reserved after its session is cancelled or expires (409 "session already exists"), so new
    sessions get a timestamp suffix and are found by prefix.
    """
    from hc_fraud_local import cde_api
    t0 = time.time()
    while True:
        sessions = cde_api.call("GET", "/sessions", params={"limit": 100}).get("sessions", [])
        mine = [s for s in sessions if s.get("name") == SESSION or str(s.get("name", "")).startswith(SESSION + "-")]
        live = sorted([s for s in mine if s.get("status") in ("RUNNING", "STARTING", "PENDING")],
                      key=lambda s: s.get("created", ""), reverse=True)
        running = [s for s in live if s["status"] == "RUNNING"]
        if running:
            return running[0]["id"]
        if not live:
            name = f"{SESSION}-{time.strftime('%m%d%H%M', time.gmtime())}"
            log(f"creating CDE Spark Connect session {name} on {COMPUTE} (ttl {TTL})")
            cde_api.call("POST", "/sessions", json={
                "name": name, "type": "spark-connect", "computeId": COMPUTE, "ttl": TTL,
                "description": "Healthcare fraud: CAI agent / app / LLM job",
                # LLM calls run as Python UDF tasks: more than one core, but stay small - on the shared compute a
                # big session left CDE batch jobs stuck in STARTING (node capacity), so max 2 x 2 cores
                "spark": {"driverCores": 1, "driverMemory": "2g", "executorCores": 2, "executorMemory": "2g",
                          "numExecutors": 1,
                          "conf": {**CATALOG_CONF, "spark.dynamicAllocation.enabled": "true",
                                   "spark.dynamicAllocation.minExecutors": "1",
                                   "spark.dynamicAllocation.maxExecutors": "2"}}})
        elif time.time() - t0 > timeout:
            raise TimeoutError(f"session {SESSION} not RUNNING after {timeout}s (status {live[0]['status']})")
        else:
            log(f"waiting for session {SESSION} ({live[0]['status']})")
        time.sleep(10)


def _forget_cached_session():
    """The builder ends in getOrCreate(), which returns PySpark's cached default session. After a reset or expiry
    that is a client of the dead CDE session (every call -> UNIMPLEMENTED), so drop the cache before reconnecting."""
    try:
        from pyspark.sql.connect.session import SparkSession as RemoteSparkSession
        RemoteSparkSession._default_session = None
        RemoteSparkSession._active_session.session = None
    except Exception:  # noqa: BLE001
        pass


def get_spark():
    install_clients()
    write_cde_config()
    sid = ensure_session()
    from cde import CDESparkConnectSession
    _forget_cached_session()
    spark = CDESparkConnectSession.builder.sessionId(sid).get()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    log(f"connected to session {SESSION} ({sid}), Spark {spark.version}")
    return spark


if __name__ == "__main__":
    s = get_spark()
    print("healthcare tables:", [r.tableName for r in s.sql("SHOW TABLES IN healthcare").collect()])
    print("python worker:", s.range(1).selectExpr("1 as x").count())
