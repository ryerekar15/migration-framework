#!/usr/bin/env bash
# One-time setup inside WSL Ubuntu: Java 17, Python 3.11 (via uv) and the project libraries.
set -euo pipefail

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q openjdk-17-jdk-headless curl ca-certificates

if ! command -v uv >/dev/null 2>&1 && [ ! -x "$HOME/.local/bin/uv" ]; then
  curl -LsSf https://astral.sh/uv/install.sh | sh
fi
export PATH="$HOME/.local/bin:$PATH"

# Keep the virtual environment in the Linux home, not in OneDrive
uv venv --python 3.11 "$HOME/venvs/migration"
uv pip install --python "$HOME/venvs/migration/bin/python" -r "$(dirname "$0")/../requirements.txt"

java -version
"$HOME/venvs/migration/bin/python" -c "import pyspark, psycopg; print('pyspark', pyspark.__version__, 'psycopg', psycopg.__version__)"
