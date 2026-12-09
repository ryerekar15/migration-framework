import psycopg
from pyspark.sql import SparkSession

URL = "jdbc:postgresql://localhost:5432/migration"
PROPS = {"user": "dev", "password": "dev", "driver": "org.postgresql.Driver"}

spark = (SparkSession.builder.appName("hello-merge")
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
    .getOrCreate())

with psycopg.connect("host=localhost dbname=migration user=dev password=dev", autocommit=True) as db:
    db.execute("CREATE TABLE IF NOT EXISTS asset (asset_num VARCHAR(20), status VARCHAR(30))")
    if db.execute("SELECT count(*) FROM asset").fetchone()[0] == 0:
        db.execute("INSERT INTO asset VALUES ('A-1', 'OPERATING'), ('A-2', 'OPERATING')")

    # Spark writes the incoming rows to a staging table, as the pipeline will
    incoming = spark.createDataFrame([("A-2", "NOT OPERATING"), ("A-3", "OPERATING")], ["asset_num", "status"])
    incoming.write.jdbc(URL, "stg_asset", mode="overwrite", properties=PROPS)

    # The same MERGE shape runs in Redshift later
    db.execute("""
      MERGE INTO asset USING stg_asset s ON asset.asset_num = s.asset_num
      WHEN MATCHED THEN UPDATE SET status = s.status
      WHEN NOT MATCHED THEN INSERT VALUES (s.asset_num, s.status)
    """)
    for row in db.execute("SELECT * FROM asset ORDER BY asset_num"):
        print(row)
