# Feature 6: sort_by, max-file-group-input-files and ignore_missing_files
# Tested on a local Spark 4.1.4 (pip install pyspark==4.1.4) with Iceberg 1.12.0.

from pyspark.sql import SparkSession
import shutil
# start from empty warehouse, checkpoint and Spark warehouse folders
for folder in ("/tmp/iceberg_warehouse", "/tmp/iceberg_spark_catalog_warehouse",
               "/tmp/spark_warehouse", "/tmp/iceberg_checkpoints"):
    shutil.rmtree(folder, ignore_errors=True)
spark = (SparkSession.builder.master("local[2]")
  .config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.sql.warehouse.dir", "file:///tmp/spark_warehouse")
  .config("spark.ui.enabled", "false")
  .config("spark.sql.shuffle.partitions", "2")
  .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  .config("spark.sql.catalog.iceberg_catalog", "org.apache.iceberg.spark.SparkCatalog")
  .config("spark.sql.catalog.iceberg_catalog.type", "hadoop")
  .config("spark.sql.catalog.iceberg_catalog.warehouse", "file:///tmp/iceberg_warehouse")
  .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
  .config("spark.sql.catalog.spark_catalog.type", "hadoop")
  .config("spark.sql.catalog.spark_catalog.warehouse", "file:///tmp/iceberg_spark_catalog_warehouse")
  .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.db")

def attempt(label, sql):
    """Run a statement and print either OK or the first line of the error."""
    try:
        spark.sql(sql)
        print(label, "-> OK", flush=True)
    except Exception as e:
        je = getattr(e, "java_exception", None)
        msg = je.getMessage() if je is not None else str(e)
        print(label, "-> ERROR:", " | ".join(l.strip() for l in msg.strip().splitlines()[:3])[:260], flush=True)


import shutil

# rewrite_manifests with sort_by
spark.sql("CREATE TABLE iceberg_catalog.db.m (id INT, region STRING) USING iceberg PARTITIONED BY (region)")
for i, r in enumerate("abc"):
    spark.sql(f"INSERT INTO iceberg_catalog.db.m VALUES ({i}, '{r}')")
print("manifests before:", spark.sql("SELECT count(*) FROM iceberg_catalog.db.m.manifests").first()[0])
spark.sql("CALL iceberg_catalog.system.rewrite_manifests(table => 'db.m', sort_by => array('region'))").show()
print("manifests after:", spark.sql("SELECT count(*) FROM iceberg_catalog.db.m.manifests").first()[0])

# rewrite_data_files with max-file-group-input-files
spark.sql("CREATE TABLE iceberg_catalog.db.f (id INT) USING iceberg")
for i in range(6):
    spark.sql(f"INSERT INTO iceberg_catalog.db.f VALUES ({i})")
print("files before:", spark.sql("SELECT count(*) FROM iceberg_catalog.db.f.files").first()[0])
spark.sql("""CALL iceberg_catalog.system.rewrite_data_files(table => 'db.f',
             options => map('min-input-files', '2', 'max-file-group-input-files', '2'))""").show()
print("files after:", spark.sql("SELECT count(*) FROM iceberg_catalog.db.f.files").first()[0])

# snapshot with ignore_missing_files: delete one partition directory of the source
spark.sql("CREATE TABLE default.src (id INT, p INT) USING parquet PARTITIONED BY (p)")
spark.sql("INSERT INTO default.src VALUES (1, 1), (2, 2)")
shutil.rmtree("/tmp/spark_warehouse/src/p=2")
attempt("snapshot without the flag",
        "CALL spark_catalog.system.snapshot(source_table => 'default.src', table => 'default.s_strict')")
spark.sql("""CALL spark_catalog.system.snapshot(source_table => 'default.src', table => 'default.s_ignore',
             ignore_missing_files => true)""").show()
print("rows in the snapshot with ignore_missing_files:", spark.sql("SELECT count(*) FROM default.s_ignore").first()[0])
