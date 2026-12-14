# Feature 5: DROP TABLE PURGE delegated to a REST catalog. Run with ./run.sh 05_rest_purge.py
# Verified on the rangareddy1988/ranga-spark4:1.0.0 image (Spark 4.1.3) with Iceberg 1.12.0. Run with ./run.sh 05_rest_purge.py

import os, sys
from pyspark.sql import SparkSession
flag = sys.argv[1] == "on"
b = (SparkSession.builder.master("local[2]")
  .config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.hadoop.fs.defaultFS", "file:///")
  .config("spark.ui.enabled", "false")
  .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  .config("spark.sql.catalog.rest_catalog", "org.apache.iceberg.spark.SparkCatalog")
  .config("spark.sql.catalog.rest_catalog.type", "rest")
  .config("spark.sql.catalog.rest_catalog.uri", "http://rest:8181")
  .config("spark.sql.catalog.rest_catalog.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
  .config("spark.sql.catalog.rest_catalog.warehouse", "file:///tmp/restwh"))
if flag:
    b = b.config("spark.sql.catalog.rest_catalog.rest-catalog-purge", "true")
spark = b.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t = "purge_on" if flag else "purge_off"
spark.sql("CREATE NAMESPACE IF NOT EXISTS rest_catalog.db")
spark.sql(f"CREATE TABLE rest_catalog.db.{t} (id INT) USING iceberg")
spark.sql(f"INSERT INTO rest_catalog.db.{t} VALUES (1), (2)")
def files():
    d = f"/tmp/restwh/db/{t}"
    return sum(len(f) for _, _, f in os.walk(d)) if os.path.exists(d) else 0
print(f"rest-catalog-purge={'true' if flag else 'false'}  files before: {files()}")
spark.sql(f"DROP TABLE rest_catalog.db.{t} PURGE")
print(f"rest-catalog-purge={'true' if flag else 'false'}  files after: {files()}")
