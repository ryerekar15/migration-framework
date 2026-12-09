"""Load the dummy CSV files into PostgreSQL as raw tables, so you can look at them with SQL.

Usage (PowerShell, from the migration-framework folder):
    wsl -u root -- bash scripts/run.sh scratch/load_raw.py ext_001

Every column is loaded as text, exactly as it is in the file (no checks, no fixes).
Tables go into the schema "raw": raw.ext_001_asset_spec, raw.preload_parks, and so on.
Running it again replaces the tables, so it is safe to rerun.
"""
import sys
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession

SCHEMA = sys.argv[2] if len(sys.argv) > 2 else "raw"
EXTRACT = sys.argv[1] if len(sys.argv) > 1 else "ext_001"
URL = "jdbc:postgresql://localhost:5432/migration"
PROPS = {"user": "dev", "password": "dev", "driver": "org.postgresql.Driver"}

folders = {
    EXTRACT: Path("data/landing/parks_assets") / EXTRACT,
    "preload": Path("data/preload/parks_assets"),
}

spark = (SparkSession.builder.appName("load-raw")
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

with psycopg.connect("host=localhost dbname=migration user=dev password=dev", autocommit=True) as db:
    db.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

    for prefix, folder in folders.items():
        if not folder.is_dir():
            sys.exit(f"Folder not found: {folder}. Did you copy the data folder into migration-framework?")
        for csv in sorted(folder.glob("*.csv")):
            table = f"{SCHEMA}.{prefix}_{csv.stem}"
            df = spark.read.csv(str(csv), header=True, inferSchema=False)
            df.write.jdbc(URL, table, mode="overwrite", properties=PROPS)
            rows = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            print(f"{table:45} {rows:>8,} rows")

spark.stop()
