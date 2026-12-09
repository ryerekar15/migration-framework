"""One place that starts Spark, so every script and test uses the same settings."""
from pyspark.sql import SparkSession

POSTGRES_DRIVER = "org.postgresql:postgresql:42.7.4"


def get_spark(app_name="migration-framework"):
    return (SparkSession.builder.appName(app_name)
            .master("local[*]")
            .config("spark.jars.packages", POSTGRES_DRIVER)   # lets Spark talk to PostgreSQL
            .config("spark.sql.shuffle.partitions", "4")       # small data: few partitions is faster
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())
