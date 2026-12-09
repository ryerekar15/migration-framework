"""Build 6: the Load step.

For each object, in load_order:
  1. take the staged rows that passed pre-validation
  2. run the load-time rules: parents (a failed parent makes the row BLOCKED),
     then the object's checks (address, spec rules)
  3. decide what to do with every row that passed (the decision table):
       not in the target yet        -> INSERT
       in the target, same row_hash -> SKIP  (nothing to write)
       in the target, new row_hash  -> UPDATE (a correction)
  4. write the passing rows and the failures to two staging tables, then run
     framework/sql/load_object.sql in one transaction: errors, record state,
     MERGE and the run report line

Objects load one at a time, so a playground that loads first counts as a
parent for the playspaces that load after it.
"""
from pyspark.sql import functions as F

from framework.steps.validate import validate_at_load


def category_of(project):
    """Spark expression: rule_id -> category (DATA, LOAD, BLOCKED) from rules.yaml."""
    pairs = []
    for rule_id, rule in project["rules"].items():
        pairs += [F.lit(rule_id), F.lit(rule["category"])]
    return F.create_map(*pairs)[F.col("rule_id")]


def load_object(spark, target, project, obj, pre_failures, run, source_rows):
    name = obj["object"]
    table = project["tables"][obj["target_table"]]
    key = table["business_key"]
    staged = spark.table(f"stg_{name}")
    target.register_views()   # fresh views of the target, including what earlier objects just loaded

    # 1-2. rules
    staged.join(pre_failures.select("_row_id"), "_row_id", "left_anti").createOrReplaceTempView(f"stg_{name}__pre_ok")
    failures = pre_failures.unionByName(validate_at_load(spark, project, obj, f"stg_{name}__pre_ok"))
    failed = (failures.join(staged.select("_row_id", "_bk"), "_row_id")
              .withColumn("category", category_of(project))
              .withColumn("state", F.when(F.col("category") == "BLOCKED", "BLOCKED").otherwise("REJECTED")))
    # one error per key and rule ('12;13' when a duplicated key failed on two rows)
    failed = (failed.groupBy(F.col("_bk").alias("business_key"), "rule_id", "category", "state")
              .agg(F.concat_ws(";", F.sort_array(F.collect_list(F.col("_row_id").cast("string")))).alias("source_row"),
                   F.first("error_message").alias("error_message"),
                   F.first("blocked_by_key").alias("blocked_by_key"))
              .localCheckpoint())

    # 3. decision table for the rows that passed
    passing = staged.join(failures.select("_row_id"), "_row_id", "left_anti")
    current = spark.table(obj["target_table"]).select(*key, F.col("row_hash").alias("_target_hash"))
    decided = (passing.join(current, key, "left")
               .withColumn("_action", F.when(F.col("_target_hash").isNull(), "INSERT")
                           .when(F.col("_target_hash") == F.col("row_hash"), "SKIP")
                           .otherwise("UPDATE"))
               .drop("_target_hash")
               .localCheckpoint())   # run it now, before the target changes

    actions = {r["_action"]: r["count"] for r in decided.groupBy("_action").count().collect()}
    states = {r["state"]: r["count"] for r in
              failures.join(staged.select("_row_id"), "_row_id")
              .withColumn("category", category_of(project))
              .groupBy(F.when(F.col("category") == "BLOCKED", "BLOCKED").otherwise("REJECTED").alias("state"))
              .count().collect()}
    counts = {"inserted": actions.get("INSERT", 0), "updated": actions.get("UPDATE", 0),
              "skipped": actions.get("SKIP", 0), "rejected": states.get("REJECTED", 0),
              "blocked": states.get("BLOCKED", 0)}

    # 4. write
    stage_table, failed_table = f"stg_{name}", f"stg_{name}_failed"
    target.write_staging(decided, stage_table)
    target.write_staging(failed, failed_table)
    statements = target.sql_file(
        "load_object.sql", stage=stage_table, failed=failed_table, object=name,
        table=obj["target_table"], target_table=obj["target_table"],
        key_match=" AND ".join(f"{obj['target_table']}.{k} = s.{k}" for k in key),
        update_set="".join(f"{c} = s.{c}, " for c in table["columns"] if c not in key),
        columns=", ".join(table["columns"]), s_columns=", ".join(f"s.{c}" for c in table["columns"]),
        run_id=run["run_id"], extract_id=run["extract_id"], extract_date=run["extract_date"],
        source_rows=source_rows, **counts)
    target.run_sql(statements)
    return counts
