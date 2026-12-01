"""Phase 6: run dbt (build the reporting views, then test them).

dbt reads the database password from environment variables. Importing src.config
loads our .env file into the environment first, so no secret is written in dbt files.
Run it like:  python -m src.run_dbt
"""

import shutil
import subprocess
import sys
from pathlib import Path

from src import config

DBT_DIR = config.PROJECT_ROOT / "dbt"


# Find the dbt program in the same folder as the running Python (our venv), else on the PATH.
# This works on Windows (venv/Scripts/dbt.exe) and in the Airflow container (/opt/dq-venv/bin/dbt).
def find_dbt():
    venv_dbt = shutil.which("dbt", path=str(Path(sys.executable).parent))
    return venv_dbt or shutil.which("dbt") or "dbt"


# Run one dbt command (e.g. "run" or "test") inside the dbt/ folder. Raise if it fails.
def run_dbt_command(command):
    args = [find_dbt(), command, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    print(f"Running: dbt {command}")
    result = subprocess.run(args, cwd=DBT_DIR)
    if result.returncode != 0:
        raise RuntimeError(f"dbt {command} failed with exit code {result.returncode}")


# Build the models and then run all tests
def run_dbt():
    run_dbt_command("run")
    run_dbt_command("test")


if __name__ == "__main__":
    try:
        run_dbt()
    except Exception as error:
        print(f"dbt failed: {error}")
        sys.exit(1)
