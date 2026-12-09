"""Build 10: one entry point that runs every step for one extract.

    python -m framework.run --project config/parks_assets --extract ext_001 --env local

Steps: register the run, read the extract (source adapter), stage it,
pre-validate it, then load each object in load_order, and print the run report.
Running the same extract twice changes nothing the second time.
"""
import argparse
import sys

from framework.adapters import source_csv
from framework.config import load_env, load_project
from framework.spark import get_spark
from framework.steps.load import load_object
from framework.steps.stage import stage_all
from framework.steps.validate import prevalidate


def make_target(spark, env, project):
    if env["target"] == "postgres":
        from framework.adapters.target_postgres import PostgresTarget
        return PostgresTarget(spark, env, project)
    if env["target"] == "redshift":
        from framework.adapters.target_redshift import RedshiftTarget
        return RedshiftTarget(spark, env, project)
    raise ValueError(f"Unknown target {env['target']} in the env file")


def run(project_dir, extract_id, env_name, spark=None, schema_suffix="", quiet=False):
    """Runs one extract. schema_suffix lets tests use their own fresh schemas."""
    project = load_project(project_dir)
    project["target"]["schema"] += schema_suffix
    project["control"]["schema"] += schema_suffix
    env = load_env(env_name)
    spark = spark or get_spark("migration-run")
    spark.sparkContext.setLogLevel("ERROR")
    say = (lambda *a: None) if quiet else print

    target = make_target(spark, env, project)
    target.ensure_tables()
    info = source_csv.read_extract_info(project, env, extract_id)
    ctl = target.ctl
    n_runs = target.query(f"SELECT count(*) FROM {ctl}.ctl_run")[0][0]
    run_info = {"run_id": f"run_{n_runs + 1:03d}", "extract_id": extract_id,
                "extract_date": info["extract_date"]}
    target.run_sql([f"INSERT INTO {ctl}.ctl_run (run_id, extract_id, extract_date, spec_version, status, started_at) "
                    f"VALUES ('{run_info['run_id']}', '{extract_id}', '{info['extract_date']}', "
                    f"'{project['spec_version']}', 'RUNNING', {target.now_sql})"])
    say(f"{run_info['run_id']}: {project['project']} {extract_id} (extract date {info['extract_date']})")

    try:
        source_counts = source_csv.register_views(spark, project, env, extract_id)
        stage_all(spark, project)
        pre = {o["object"]: prevalidate(spark, o) for o in project["objects"]}
        report = {}
        for obj in project["objects"]:
            name = obj["object"]
            c = load_object(spark, target, project, obj, pre[name], run_info, source_counts[name])
            report[name] = c
            say(f"  {name:22} {source_counts[name]:>7,} in source -> {c['inserted']:,} inserted, "
                f"{c['updated']:,} updated, {c['skipped']:,} skipped, {c['rejected']:,} rejected, "
                f"{c['blocked']:,} blocked")
    except Exception:
        target.run_sql([f"UPDATE {ctl}.ctl_run SET status = 'FAILED', finished_at = {target.now_sql} "
                        f"WHERE run_id = '{run_info['run_id']}'"])
        raise
    target.run_sql([f"UPDATE {ctl}.ctl_run SET status = 'SUCCEEDED', finished_at = {target.now_sql} "
                    f"WHERE run_id = '{run_info['run_id']}'"])
    say(f"{run_info['run_id']} finished.")
    return run_info["run_id"], report


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run the migration pipeline for one extract.")
    parser.add_argument("--project", required=True, help="config folder, e.g. config/parks_assets")
    parser.add_argument("--extract", required=True, help="extract id, e.g. ext_001")
    parser.add_argument("--env", default="local", help="local, dev, or a path to an env .yaml file")
    args = parser.parse_args(argv)
    run(args.project, args.extract, args.env)


if __name__ == "__main__":
    sys.exit(main())
