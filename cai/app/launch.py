"""Cloudera AI Application entry point: installs dependencies, then serves the Fraud Case Console on CDSW_APP_PORT."""
import os
import subprocess
import sys

try:
    HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:  # CAI runs scripts in a kernel without __file__; cwd is the project root
    HERE = os.path.join(os.environ.get("HC_PROJECT_ROOT", os.getcwd()), "cai", "app")
sys.path.insert(0, os.path.dirname(HERE))

try:
    import streamlit  # noqa: F401
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check",
                           "-r", os.path.join(os.path.dirname(HERE), "requirements.txt")])

import bootstrap  # noqa: E402

bootstrap.install_clients()       # CDE Spark Connect client (the session itself is created on first page load)

port = os.environ.get("CDSW_APP_PORT", "8080")
os.execvp(sys.executable, [sys.executable, "-m", "streamlit", "run", os.path.join(HERE, "app.py"),
                           "--server.port", port, "--server.address", "127.0.0.1", "--server.headless", "true",
                           "--server.enableCORS", "false", "--server.enableXsrfProtection", "false",
                           "--browser.gatherUsageStats", "false"])
