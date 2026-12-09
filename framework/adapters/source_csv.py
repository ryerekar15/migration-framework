"""Build 2: the CSV source adapter.

Reads one extract folder (one CSV per object) into Spark temp views named
src_<object>, for example src_location_playspace. Every column is read as text,
exactly as the source owner sent it; the Stage step cleans it up.

Each row gets _row_id: its data row number in the file (1 = the first row after
the header), so an error can point the source owner at the exact row.

Try it (prints the row count of every file):
    python -m framework.adapters.source_csv config/parks_assets ext_001
"""
import json
import sys
from pathlib import Path

from pyspark.sql.types import LongType, StructField, StructType


def folder_for(project, env, obj, extract_id):
    key = "extract_path" if obj["source"] == "extract" else "preload_path"
    return project["source"][key].format(data_root=env["data_root"], extract_id=extract_id)


def read_extract_info(project, env, extract_id):
    """extract.json says when the extract was taken and whether it is a full snapshot."""
    path = Path(project["source"]["extract_path"].format(data_root=env["data_root"],
                                                          extract_id=extract_id)) / "extract.json"
    if not path.is_file():
        raise FileNotFoundError(f"No extract.json in {path.parent}. Is the data folder in place?")
    return json.loads(path.read_text())


def read_object(spark, path):
    """One CSV file as a DataFrame of strings, plus _row_id."""
    df = spark.read.csv(path, header=True, inferSchema=False)
    # zipWithIndex numbers the rows in file order: 0, 1, 2, ...
    schema = StructType(df.schema.fields + [StructField("_row_id", LongType(), False)])
    rows = df.rdd.zipWithIndex().map(lambda pair: tuple(pair[0]) + (pair[1] + 1,))
    return spark.createDataFrame(rows, schema)


def register_views(spark, project, env, extract_id):
    """Creates src_<object> for every object; returns {object: row count}."""
    counts = {}
    for obj in project["objects"]:
        path = str(Path(folder_for(project, env, obj, extract_id)) / obj["file"])
        if not Path(path).is_file():
            raise FileNotFoundError(f"Missing file for {obj['object']}: {path}")
        df = read_object(spark, path).cache()
        df.createOrReplaceTempView(f"src_{obj['object']}")
        counts[obj["object"]] = df.count()
    return counts


if __name__ == "__main__":
    from framework.config import load_env, load_project
    from framework.spark import get_spark

    if len(sys.argv) < 3:
        sys.exit("Usage: python -m framework.adapters.source_csv config/<project> <extract_id> [env]")
    project = load_project(sys.argv[1])
    env = load_env(sys.argv[3] if len(sys.argv) > 3 else "local")
    spark = get_spark("source-csv")
    spark.sparkContext.setLogLevel("ERROR")
    info = read_extract_info(project, env, sys.argv[2])
    print(f"{sys.argv[2]}: extract_date {info['extract_date']}, snapshot {info['snapshot']}")
    for name, n in register_views(spark, project, env, sys.argv[2]).items():
        print(f"  src_{name:24} {n:>8,} rows")
