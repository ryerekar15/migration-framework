#!/usr/bin/env bash
# Run a project Python file inside WSL with the project venv.
# Usage (from PowerShell):  wsl -u root -- bash scripts/run.sh scratch/hello_merge.py
set -euo pipefail
VENV="$HOME/venvs/migration"
export PYSPARK_PYTHON="$VENV/bin/python"        # Spark workers must use the same Python as the driver
export PYSPARK_DRIVER_PYTHON="$VENV/bin/python"
cd "$(dirname "$0")/.."
exec "$VENV/bin/python" "$@"
