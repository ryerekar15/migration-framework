"""Build 5: the validation rules.

Every rule is one SQL file in framework/sql/rules/ that returns the failing rows
(_row_id and an error_message). Rules run in order, and each rule only sees the
rows that passed the rules before it, so a row gets only its FIRST failing rule.

Two phases:
  pre-validation  R-GEN-01, R-GEN-02, R-GEN-03: need only the staged extract,
                  so they run for every object before anything loads.
  load-time       parent checks and the object's "checks" list (address, spec
                  rules): they read the target, so they run when the object's
                  turn comes in load order (load.py calls them).

Try it (pre-validates ext_001 and counts failures per object and rule):
    python -m framework.steps.validate config/parks_assets ext_001
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F

RULES_DIR = Path(__file__).resolve().parent.parent / "sql" / "rules"
FAILURE_COLUMNS = ["_row_id", "rule_id", "error_message", "blocked_by_key"]


def first_match(columns, condition):
    """CASE WHEN a <condition> THEN 'a' WHEN b ... END: names the first column that fails."""
    return "CASE " + " ".join(f"WHEN {condition.format(c=c, n=n)} THEN '{c}'" for c, n in columns) + " END"


def pre_rules(obj):
    """(rule_id, sql file, params) for the pre-validation phase."""
    req = [(c, None) for c in obj["required"]]
    rules = [("R-GEN-01", "R-GEN-01.sql", {
                 "first_empty_column": first_match(req, "{c} IS NULL"),
                 "any_required_empty": " OR ".join(f"{c} IS NULL" for c, _ in req)}),
             ("R-GEN-02", "R-GEN-02.sql", {})]
    if obj["max_length"]:
        long_cols = list(obj["max_length"].items())
        rules.append(("R-GEN-03", "R-GEN-03.sql", {
            "first_long_column": first_match(long_cols, "length({c}) > {n}"),
            "any_too_long": " OR ".join(f"length({c}) > {n}" for c, n in long_cols)}))
    return rules


def load_rules(project, obj):
    """(rule_id, sql file, params) for the load-time phase: parents first, then checks."""
    rules = []
    for p in obj["parents"]:
        parent_table, parent_column = p["references"].split(".")
        parent_key = project["tables"][parent_table]["business_key"]
        # The parent's key columns: the link column for the referenced column, same-named columns for the rest
        # (location_id = r.parent_location_id AND site_id = r.site_id).
        child_col = {k: (p["column"] if k == parent_column else k) for k in parent_key}
        match = " AND ".join(f"p.{k} = r.{child_col[k]}" for k in parent_key)
        bk_parts = []
        for i, k in enumerate(parent_key):
            bk_parts += [f"'{'' if i == 0 else ', '}{k}='", f"r.{child_col[k]}"]
        rules.append((p["rule_on_missing"], "parent_exists.sql", {
            "column": p["column"], "parent_table": parent_table, "parent_column": parent_column,
            "parent_match": match, "parent_bk": "concat(" + ", ".join(bk_parts) + ")",
            "rule_on_missing": p["rule_on_missing"], "rule_on_blocked": p["rule_on_blocked"]}))
    for c in obj["checks"]:
        rules.append((c["rule"], c["sql"], c.get("params", {})))
    return rules


def run_rules(spark, view, rules):
    """Runs the rules in order over the view; returns one failure row per failing _row_id."""
    failures = None
    for i, (rule_id, sql_file, params) in enumerate(rules):
        rows = spark.table(view)
        if failures is not None:   # later rules only see rows that passed so far
            rows = rows.join(failures.select("_row_id"), "_row_id", "left_anti")
        rows.createOrReplaceTempView(f"{view}__rule{i}")
        sql = (RULES_DIR / sql_file).read_text().format(rows=f"{view}__rule{i}", **params)
        found = spark.sql(sql)
        if "rule_id" not in found.columns:
            found = found.withColumn("rule_id", F.lit(rule_id))
        if "blocked_by_key" not in found.columns:
            found = found.withColumn("blocked_by_key", F.lit(None).cast("string"))
        # localCheckpoint runs the query now and keeps the result, so it cannot change later
        found = found.select(*FAILURE_COLUMNS).dropDuplicates(["_row_id"]).localCheckpoint()
        failures = found if failures is None else failures.unionByName(found)
    if failures is None:
        failures = spark.createDataFrame([], "_row_id long, rule_id string, error_message string, "
                                             "blocked_by_key string")
    return failures


def prevalidate(spark, obj):
    return run_rules(spark, f"stg_{obj['object']}", pre_rules(obj))


def validate_at_load(spark, project, obj, view):
    return run_rules(spark, view, load_rules(project, obj))


if __name__ == "__main__":
    from framework.adapters import source_csv
    from framework.config import load_env, load_project
    from framework.spark import get_spark
    from framework.steps.stage import stage_all

    project = load_project(sys.argv[1])
    env = load_env(sys.argv[3] if len(sys.argv) > 3 else "local")
    spark = get_spark("validate")
    spark.sparkContext.setLogLevel("ERROR")
    source_csv.register_views(spark, project, env, sys.argv[2])
    stage_all(spark, project)
    for obj in project["objects"]:
        counts = prevalidate(spark, obj).groupBy("rule_id").count().orderBy("rule_id").collect()
        print(f"{obj['object']:22} " + (", ".join(f"{r['rule_id']}: {r['count']}" for r in counts) or "no failures"))
