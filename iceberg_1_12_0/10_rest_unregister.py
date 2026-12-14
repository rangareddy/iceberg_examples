# Feature 5 (continued): the REST unregister endpoint drops a table from the catalog and keeps its files.
# Tested on a local Spark 4.1.4 (pip install pyspark==4.1.4) with Iceberg 1.12.0. Run with ./run-rest.sh, which starts the REST catalog first

import json, os, urllib.error, urllib.request
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[2]")
  .config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.ui.enabled", "false")
  .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  .config("spark.sql.catalog.rest_catalog", "org.apache.iceberg.spark.SparkCatalog")
  .config("spark.sql.catalog.rest_catalog.type", "rest")
  .config("spark.sql.catalog.rest_catalog.uri", "http://localhost:8181")
  .config("spark.sql.catalog.rest_catalog.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
  .config("spark.sql.catalog.rest_catalog.warehouse", "file:///tmp/iceberg_warehouse")
  .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
BASE = "http://localhost:8181/v1"

def call(method, path):
    req = urllib.request.Request(BASE + path, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:200]

spark.sql("CREATE NAMESPACE IF NOT EXISTS rest_catalog.db")
spark.sql("DROP TABLE IF EXISTS rest_catalog.db.keep PURGE")
spark.sql("CREATE TABLE rest_catalog.db.keep (id INT) USING iceberg")
spark.sql("INSERT INTO rest_catalog.db.keep VALUES (1), (2), (3)")
files = lambda: sum(len(f) for _, _, f in os.walk("/tmp/iceberg_warehouse/db/keep"))
print("files before unregister:", files())

status, body = call("POST", "/namespaces/db/tables/keep/unregister")
print("unregister status:", status, body[:160].replace("\n", " "))
print("files after unregister :", files())
tables = [r.tableName for r in spark.sql("SHOW TABLES IN rest_catalog.db").collect()]
print("tables listed after unregister:", tables)

# The files are still there, so the table can be registered again from its last metadata file.
meta = sorted(f for f in os.listdir("/tmp/iceberg_warehouse/db/keep/metadata") if f.endswith(".metadata.json"))[-1]
spark.sql(f"""CALL rest_catalog.system.register_table(table => 'db.keep',
              metadata_file => 'file:///tmp/iceberg_warehouse/db/keep/metadata/{meta}')""").show(truncate=False)
print("rows after register:", spark.sql("SELECT count(*) FROM rest_catalog.db.keep").first()[0])

