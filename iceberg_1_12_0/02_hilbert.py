# Feature 2: Hilbert clustering next to Z-order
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


spark.sql("SET spark.sql.geospatial.enabled=true")
base = spark.range(400000).selectExpr(
    "cast(rand(1) * 1000 as int) AS device_id",
    "timestamp_seconds(1700000000 + cast(rand(2) * 1000000 as bigint)) AS event_ts",
    "uuid() AS payload").cache()
base.count()

def make(name):
    spark.sql(f"""CREATE TABLE iceberg_catalog.db.{name} (device_id INT, event_ts TIMESTAMP, payload STRING) USING iceberg
                  TBLPROPERTIES ('write.target-file-size-bytes'='1048576')""")
    base.repartition(15).writeTo(f"iceberg_catalog.db.{name}").append()

def can_match(name):
    return spark.sql(f"""
      SELECT count(*) AS files,
        sum(CASE WHEN readable_metrics.device_id.upper_bound >= 100
                  AND readable_metrics.device_id.lower_bound <= 119
                  AND readable_metrics.event_ts.upper_bound >= timestamp_seconds(1700300000)
                  AND readable_metrics.event_ts.lower_bound <= timestamp_seconds(1700400000)
                 THEN 1 ELSE 0 END) AS files_that_can_match
      FROM iceberg_catalog.db.{name}.files""").first()

for name, order in [("unsorted", None), ("zordered", "zorder(device_id, event_ts)"),
                    ("hilberted", "hilbert(device_id, event_ts)")]:
    make(name)
    if order:
        r = spark.sql(f"""CALL iceberg_catalog.system.rewrite_data_files(table => 'db.{name}', strategy => 'sort',
                          sort_order => '{order}')""").first()
        print(name, "rewritten files:", r[0], "added files:", r[1])
    f = can_match(name)
    print(name, "files:", f[0], "files that can match the filter:", f[1], flush=True)

attempt("zorder and hilbert in one sort order", """CALL iceberg_catalog.system.rewrite_data_files(table => 'db.unsorted',
    strategy => 'sort', sort_order => 'zorder(device_id), hilbert(event_ts)')""")
attempt("Z-order option on hilbert", """CALL iceberg_catalog.system.rewrite_data_files(table => 'db.unsorted',
    strategy => 'sort', sort_order => 'hilbert(device_id, event_ts)',
    options => map('max-output-size', '1000'))""")

# A table that is already one well-sized file is skipped unless rewrite-all is set
spark.sql("CREATE TABLE iceberg_catalog.db.small (device_id INT, event_ts TIMESTAMP) USING iceberg")
spark.range(5000).selectExpr("cast(id % 100 as int) AS device_id", "timestamp_seconds(1700000000 + id) AS event_ts").coalesce(1).writeTo("iceberg_catalog.db.small").append()
r = spark.sql("""CALL iceberg_catalog.system.rewrite_data_files(table => 'db.small', strategy => 'sort',
                 sort_order => 'hilbert(device_id, event_ts)')""").first()
print("single file, plain call, rewritten:", r[0])
r = spark.sql("""CALL iceberg_catalog.system.rewrite_data_files(table => 'db.small', strategy => 'sort',
                 sort_order => 'hilbert(device_id, event_ts)', options => map('rewrite-all', 'true'))""").first()
print("single file, rewrite-all, rewritten:", r[0])
