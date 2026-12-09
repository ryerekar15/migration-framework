"""Build 3: the PostgreSQL target adapter (the laptop stand-in for Redshift).

What it does:
  - creates the target (tgt_) and control (ctl_) tables if they are missing
  - reads target tables into Spark, as temp views with the same names (tgt_location, ...)
  - writes a Spark DataFrame to a staging table
  - runs SQL statements in one transaction (the MERGE and the state updates)

target_redshift.py has the same methods, so the rest of the code never knows
which database it is talking to.

Try it (creates the tables, then lists them):
    python -m framework.adapters.target_postgres config/parks_assets
"""
import sys
from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
AUDIT_COLUMNS = """row_hash CHAR(64),
    loaded_from_extract VARCHAR(20),
    extract_date DATE,
    last_run_id VARCHAR(20),
    loaded_at TIMESTAMP,
    target_updated_at TIMESTAMP"""


class PostgresTarget:
    now_sql = "now()"   # SQL for "the current time" in this database

    def __init__(self, spark, env, project):
        self.spark = spark
        self.project = project
        self.tgt = project["target"]["schema"]
        self.ctl = project["control"]["schema"]
        self.dsn = (f"host={env['host']} port={env.get('port', 5432)} dbname={env['database']} "
                    f"user={env['user']} password={env['password']}")
        self.url = f"jdbc:postgresql://{env['host']}:{env.get('port', 5432)}/{env['database']}"
        self.props = {"user": env["user"], "password": env["password"], "driver": "org.postgresql.Driver"}

    # ---- setup -----------------------------------------------------------
    def ensure_tables(self):
        statements = [f"CREATE SCHEMA IF NOT EXISTS {self.tgt}"]
        for name, t in self.project["tables"].items():
            cols = ",\n    ".join(f"{c} VARCHAR(256)" for c in t["columns"])
            statements.append(f"CREATE TABLE IF NOT EXISTS {self.tgt}.{name} (\n    {cols},\n    "
                              f"{AUDIT_COLUMNS},\n    PRIMARY KEY ({', '.join(t['business_key'])}))")
        statements += self.sql_file("postgres/control_tables.sql")
        self.run_sql(statements)

    def sql_file(self, name, **params):
        """Reads a .sql file, fills in {tgt}, {ctl} and params, splits it into statements."""
        text = (SQL_DIR / name).read_text().format(tgt=self.tgt, ctl=self.ctl, now=self.now_sql, **params)
        text = "\n".join(line.split("--")[0] for line in text.splitlines())   # drop -- comments
        return [s.strip() for s in text.split(";") if s.strip()]

    # ---- reading ---------------------------------------------------------
    def read_table(self, schema, table):
        return self.spark.read.jdbc(self.url, f"{schema}.{table}", properties=self.props)

    def register_views(self):
        """Target tables as Spark views (tgt_location, ...) plus ctl_failed: the records that did not load.
        The views are lazy: each query reads the current data from the database."""
        for name in self.project["tables"]:
            self.read_table(self.tgt, name).createOrReplaceTempView(name)
        (self.read_table(self.ctl, "ctl_record_state")
         .filter("state IN ('REJECTED', 'BLOCKED')").createOrReplaceTempView("ctl_failed"))

    def query(self, sql, params=None):
        with psycopg.connect(self.dsn) as db:
            return db.execute(sql, params).fetchall()

    # ---- writing ---------------------------------------------------------
    def write_staging(self, df, name):
        """Replaces {ctl}.<name> with the DataFrame's rows."""
        df.write.jdbc(self.url, f"{self.ctl}.{name}", mode="overwrite", properties=self.props)

    def run_sql(self, statements):
        """Runs all statements in ONE transaction: all of them happen, or none."""
        with psycopg.connect(self.dsn) as db:      # commits at the end, rolls back on error
            for s in statements:
                db.execute(s)


if __name__ == "__main__":
    from framework.config import load_env, load_project
    from framework.spark import get_spark

    project = load_project(sys.argv[1] if len(sys.argv) > 1 else "config/parks_assets")
    env = load_env(sys.argv[2] if len(sys.argv) > 2 else "local")
    target = PostgresTarget(get_spark("target-postgres"), env, project)
    target.ensure_tables()
    rows = target.query("SELECT table_schema, table_name FROM information_schema.tables "
                        "WHERE table_schema IN (%s, %s) ORDER BY 1, 2", (target.tgt, target.ctl))
    for schema, table in rows:
        print(f"{schema}.{table}")
