# Feature 5: DROP TABLE PURGE delegated to a REST catalog. Run with ./run-rest.sh
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run-rest.sh, which starts the REST server first, or paste it into the PySpark shell once that server is up.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

import os

spark.sql("CREATE NAMESPACE IF NOT EXISTS rest_catalog.rest_db")

def files_on_disk(table):
    folder = f"/tmp/iceberg_warehouse/rest_db/{table}"
    return sum(len(files) for _, _, files in os.walk(folder)) if os.path.exists(folder) else 0

for catalog, table in [("rest_catalog", "orders_default_purge"),
                       ("rest_purge_catalog", "orders_delegated_purge")]:
    spark.sql(f"CREATE TABLE {catalog}.rest_db.{table} (id INT) USING iceberg")
    spark.sql(f"INSERT INTO {catalog}.rest_db.{table} VALUES (1), (2)")
    print(f"{catalog}: files before the drop: {files_on_disk(table)}")
    spark.sql(f"DROP TABLE {catalog}.rest_db.{table} PURGE")
    print(f"{catalog}: files after the drop:  {files_on_disk(table)}")
