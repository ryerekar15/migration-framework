# migration-framework

Asset migration and reconciliation pipeline (Spark + PostgreSQL locally, Glue + Redshift on AWS).

## Local setup (done once, Windows + WSL2)

- WSL2 with Ubuntu 24.04, Docker Desktop (WSL 2 engine)
- Inside Ubuntu: Java 17, Python 3.11 venv at `/root/venvs/migration`, libraries from `requirements.txt`
  (rerun `scripts/setup_wsl.sh` to rebuild it)
- PostgreSQL 16 in Docker, container `pg`, database `migration`, user/password `dev`/`dev`, port 5432

## Everyday use (PowerShell, from this folder)

```powershell
docker start pg
```

```powershell
wsl -u root -- bash scripts/run.sh scratch/hello_merge.py
```

`scripts/run.sh` runs any project Python file with the venv and sets `PYSPARK_PYTHON`
so Spark's workers use the same Python as the driver.
