"""Shared test setup.

spark  - one Spark session for the whole test run (starting Spark is slow)
fresh  - a clean pair of schemas for each test (tgt_parks_assets_t1a2b3c4, ...),
         dropped again when the test ends, so tests never see each other's data
"""
import uuid
from pathlib import Path

import psycopg
import pytest

from framework.config import load_env
from framework.run import run
from framework.spark import get_spark

ENV = str(Path(__file__).parent / "fixtures" / "env_test.yaml")
PROJECT = "config/parks_assets"


@pytest.fixture(scope="session")
def spark():
    s = get_spark("tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


class Pipeline:
    def __init__(self, spark):
        self.spark = spark
        self.suffix = "_t" + uuid.uuid4().hex[:8]
        self.tgt = "tgt_parks_assets" + self.suffix
        self.ctl = "ctl_parks_assets" + self.suffix
        env = load_env(ENV)
        self.dsn = f"host={env['host']} dbname={env['database']} user={env['user']} password={env['password']}"

    def run(self, extract_id):
        """Runs the pipeline; returns {object: counts} for that run."""
        return run(PROJECT, extract_id, ENV, spark=self.spark, schema_suffix=self.suffix, quiet=True)[1]

    def query(self, sql):
        with psycopg.connect(self.dsn) as db:
            return db.execute(sql.format(tgt=self.tgt, ctl=self.ctl)).fetchall()

    def drop(self):
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute(f"DROP SCHEMA IF EXISTS {self.tgt} CASCADE")
            db.execute(f"DROP SCHEMA IF EXISTS {self.ctl} CASCADE")


@pytest.fixture
def fresh(spark):
    p = Pipeline(spark)
    yield p
    p.drop()
