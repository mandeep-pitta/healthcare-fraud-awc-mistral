"""Minimal client for the CDE 2.0 jobs API on Cloudera Anywhere Cloud (needs only `requests`).

Configuration (environment variables win over files):
  CDE_DE_ENDPOINT       or  de-endpoint   in ~/.cde/config.yaml  (bare jobs host, no /api/v1)
  CDE_AWC_ENDPOINT      or  awc-endpoint  in ~/.cde/config.yaml  (Anywhere Cloud console URL)
  CDE_AWC_CLIENT_ID     or  awc_client_id     in ~/.cde/credentials [default]
  CDE_AWC_CLIENT_SECRET or  awc_client_secret in ~/.cde/credentials [default]
  CDE_CONFIG            path to an alternative config.yaml
"""
import configparser
import os
import time

import requests

TERMINAL = {"succeeded", "failed", "killed", "cancelled", "canceled", "error"}
_token_cache = {"value": None, "expires": 0.0}


def _read_config():
    path = os.environ.get("CDE_CONFIG", os.path.expanduser("~/.cde/config.yaml"))
    cfg = {}
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                if ":" in line and not line.lstrip().startswith("#"):
                    k, v = line.split(":", 1)
                    cfg[k.strip()] = v.strip().strip("'\"")
    return cfg


def settings():
    cfg = _read_config()
    creds_path = cfg.get("credentials-file", os.path.expanduser("~/.cde/credentials"))
    creds = configparser.ConfigParser()
    if os.path.exists(creds_path):
        creds.read(creds_path)
    sec = creds["default"] if "default" in creds else {}
    s = {
        "de_endpoint": os.environ.get("CDE_DE_ENDPOINT", cfg.get("de-endpoint", "")).rstrip("/"),
        "awc_endpoint": os.environ.get("CDE_AWC_ENDPOINT", cfg.get("awc-endpoint", "")).rstrip("/"),
        "client_id": os.environ.get("CDE_AWC_CLIENT_ID", sec.get("awc_client_id", "")).strip(),
        "client_secret": os.environ.get("CDE_AWC_CLIENT_SECRET", sec.get("awc_client_secret", "")).strip(),
    }
    missing = [k for k, v in s.items() if not v]
    if missing:
        raise RuntimeError(f"CDE API settings missing: {missing} (see cde_api.py docstring)")
    return s


def token():
    """AWC platform bearer token (client-credentials grant), cached for 50 minutes."""
    if _token_cache["value"] and time.time() < _token_cache["expires"]:
        return _token_cache["value"]
    s = settings()
    r = requests.post(f"{s['awc_endpoint']}/api/v1/auth/access-keys/token",
                      data={"grant_type": "client_credentials"},
                      auth=(s["client_id"], s["client_secret"]), timeout=30)
    if r.status_code == 401:
        raise RuntimeError("AWC token request failed: invalid access key")
    r.raise_for_status()
    _token_cache.update(value=r.json()["access_token"], expires=time.time() + 50 * 60)
    return _token_cache["value"]


def call(method, path, ok=(200, 201, 204), **kw):
    url = settings()["de_endpoint"] + "/api/v1" + path
    headers = {"Authorization": f"Bearer {token()}", **kw.pop("headers", {})}
    r = requests.request(method, url, headers=headers, timeout=kw.pop("timeout", 60), **kw)
    if r.status_code not in ok:
        raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
    try:
        return r.json()
    except ValueError:
        return r.text


def find(kind, name):
    """Find a job or resource by name ('jobs' / 'resources')."""
    offset = 0
    while True:
        page = call("GET", f"/{kind}", params={"limit": 100, "offset": offset})
        for item in page.get(kind, []):
            if item.get("name") == name:
                return item
        if not page.get("meta", {}).get("hasNext"):
            return None
        offset += 100


def trigger_run(job_name, compute_id=None, overrides=None):
    job = find("jobs", job_name)
    if not job:
        raise RuntimeError(f"CDE job '{job_name}' not found")
    body = {"jobId": job["id"], "computeId": compute_id or job.get("computeId")}
    if overrides:
        body["overrides"] = overrides
    r = call("POST", "/runs", json=body)
    return r.get("id") or r.get("runId")


def run_status(run_id):
    info = call("GET", f"/runs/{run_id}")
    return str(info.get("status") or info.get("state"))


def wait_run(run_id, timeout=0, poll=15, log=print):
    """Poll until the run ends; cancel it if `timeout` seconds pass (0 = no limit)."""
    t0, last = time.time(), None
    while True:
        st = run_status(run_id)
        if st != last:
            log(f"[cde] run {run_id} {int(time.time() - t0)}s status={st}")
            last = st
        if st.lower() in TERMINAL:
            return st
        if timeout and time.time() - t0 > timeout:
            call("POST", f"/runs/{run_id}/cancel", ok=(200, 202, 204))
            log(f"[cde] run {run_id} cancelled after {timeout}s timeout")
            return "TIMEOUT"
        time.sleep(poll)


def run_log_lines(run_id, log_type="driver/stdout", keep=("[", "=====")):
    r = requests.get(settings()["de_endpoint"] + f"/api/v1/runs/{run_id}/logs",
                     headers={"Authorization": f"Bearer {token()}"},
                     params={"type": log_type}, timeout=60)
    lines = r.text.splitlines() if r.ok else []
    return [l for l in lines if l.startswith(keep) or "Error" in l or "Exception" in l]
