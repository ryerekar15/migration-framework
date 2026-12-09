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

## Step 3: the pipeline on your laptop

The data from Step 2 goes in `data/` (not in Git): `data/landing/`, `data/preload/`, `data/answers/`.

Run one extract (PowerShell, from this folder):

```powershell
wsl -u root -- bash scripts/run.sh -m framework.run --project config/parks_assets --extract ext_001 --env local
```

Check the error table against the answer files:

```powershell
wsl -u root -- bash scripts/run.sh scripts/check_answers.py ext_001
```

Run the tests (T1 to T4 and T8, on the tiny data in `tests/fixtures/data`, about 3 minutes):

```powershell
wsl -u root -- bash scripts/run.sh -m pytest tests/test_load.py -v
```

### What each piece does

| Build | File | What it does |
| --- | --- | --- |
| 1 | `framework/config.py` | Reads `config/parks_assets/` (project, objects, maps, rules) and checks it |
| 2 | `framework/adapters/source_csv.py` | Reads one extract folder into Spark views `src_<object>` |
| 3 | `framework/adapters/target_postgres.py` | Creates the `tgt_` and `ctl_` tables, reads and writes PostgreSQL |
| 4 | `framework/steps/stage.py` + `sql/stage.sql` | Trim, constants, value maps, business key, row_hash |
| 5 | `framework/steps/validate.py` + `sql/rules/*.sql` | One SQL file per rule; a row gets its first failing rule |
| 6 | `framework/steps/load.py` + `sql/load_object.sql` | Parents (BLOCKED cascade), decision table, errors, MERGE |
| 10 | `framework/run.py` | Runs all of it for one extract and prints the run report |

Useful queries (in psql: `docker exec -it pg psql -U dev -d migration`):

```sql
SELECT * FROM ctl_parks_assets.ctl_run_object WHERE run_id = 'run_001';
SELECT rule_id, category, status, count(*) FROM ctl_parks_assets.ctl_load_error GROUP BY 1, 2, 3 ORDER BY 1;
```

To start over, drop both schemas: `DROP SCHEMA tgt_parks_assets CASCADE; DROP SCHEMA ctl_parks_assets CASCADE;`
