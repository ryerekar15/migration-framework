"""Build 4: the Stage step.

For each object, turns src_<object> (raw text from the CSV) into stg_<object>:
  1. trim every text value; an empty value becomes NULL
  2. add constants (site_id, class_id, ...) and defaults
  3. apply value maps (INVALID -> NOT OPERATING, 'Cedar Weave' -> Engineered Wood Fibre)
  4. add _bk, the business key as text, and row_hash, a SHA-256 of the target
     columns in a fixed order. The same row always gets the same hash, so a later
     extract can tell "unchanged" from "corrected".

The SQL is in framework/sql/stage.sql; this file only fills in its blanks.

Try it (stages ext_001 and shows a few mapped surface values):
    python -m framework.steps.stage config/parks_assets ext_001
"""
import sys
from pathlib import Path

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
NULL_TOKEN = "<NULL>"   # how a NULL is written into the hash, so NULL and '' differ


def lit(value):
    """A Python value as a Spark SQL string literal."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\'") + "'"


def column_expr(col, obj, source_cols, maps):
    if col in obj["constants"]:
        return f"{lit(obj['constants'][col])} AS {col}"
    if col in source_cols:
        expr = f"NULLIF(trim({col}), '')"
    elif col in obj["defaults"]:
        expr = "NULL"
    else:
        raise ValueError(f"{obj['object']}: column {col} is not in {obj['file']} and has no constant "
                         f"or default (columns in the file: {', '.join(sorted(source_cols))})")
    if col in obj["defaults"]:
        expr = f"coalesce({expr}, {lit(obj['defaults'][col])})"
    if col in obj["value_maps"]:
        spec = obj["value_maps"][col]
        when = f"({spec['when']}) AND " if spec["when"] else ""
        cases = " ".join(f"WHEN {when}{expr} = {lit(src)} THEN {lit(tgt)}"
                         for src, tgt in maps[spec["map"]].items())
        expr = f"CASE {cases} ELSE {expr} END"
    return f"{expr} AS {col}"


def stage_sql(project, obj, source_cols):
    table = project["tables"][obj["target_table"]]
    columns = ",\n           ".join(column_expr(c, obj, source_cols, project["maps"])
                                    for c in table["columns"])
    bk_parts = []
    for i, c in enumerate(table["business_key"]):
        bk_parts += [lit(("" if i == 0 else ", ") + c + "="), f"coalesce({c}, '')"]
    hash_input = "concat_ws(chr(31), " + ", ".join(
        f"coalesce({c}, {lit(NULL_TOKEN)})" for c in table["columns"]) + ")"
    return (SQL_DIR / "stage.sql").read_text().format(
        columns=columns, object=obj["object"], business_key="concat(" + ", ".join(bk_parts) + ")",
        hash_input=hash_input)


def stage_all(spark, project):
    """Creates stg_<object> for every object (src_<object> views must exist)."""
    for obj in project["objects"]:
        source_cols = set(spark.table(f"src_{obj['object']}").columns) - {"_row_id"}
        spark.sql(stage_sql(project, obj, source_cols)).createOrReplaceTempView(f"stg_{obj['object']}")


if __name__ == "__main__":
    from framework.adapters import source_csv
    from framework.config import load_env, load_project
    from framework.spark import get_spark

    project = load_project(sys.argv[1])
    env = load_env(sys.argv[3] if len(sys.argv) > 3 else "local")
    spark = get_spark("stage")
    spark.sparkContext.setLogLevel("ERROR")
    source_csv.register_views(spark, project, env, sys.argv[2])
    stage_all(spark, project)
    print("Surface values before and after staging:")
    spark.sql("""SELECT concat('''', s.value, '''') AS source_value, g.value AS staged_value, count(*) AS n
                 FROM src_location_spec s JOIN stg_location_spec g USING (_row_id)
                 WHERE s.attr_id = 'SURFACE_TYPE' GROUP BY 1, 2 ORDER BY 1""").show(truncate=False)
    spark.sql("SELECT _row_id, _bk, status, row_hash FROM stg_location_playspace LIMIT 3").show(truncate=False)
