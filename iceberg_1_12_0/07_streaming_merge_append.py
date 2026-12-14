# Feature 7: merge-append for Structured Streaming writes
# Verified on the rangareddy1988/ranga-spark4:1.0.0 image (Spark 4.1.3) with Iceberg 1.12.0. Run with ./run.sh 07_streaming_merge_append.py

from pyspark.sql import SparkSession
import shutil
shutil.rmtree("/tmp/lab112", ignore_errors=True)
spark = (SparkSession.builder.master("local[2]")
  .config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.hadoop.fs.defaultFS", "file:///")
  .config("spark.sql.warehouse.dir", "file:///tmp/lab112/sw")
  .config("spark.ui.enabled", "false")
  .config("spark.sql.shuffle.partitions", "2")
  .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  .config("spark.sql.catalog.iceberg_catalog", "org.apache.iceberg.spark.SparkCatalog")
  .config("spark.sql.catalog.iceberg_catalog.type", "hadoop")
  .config("spark.sql.catalog.iceberg_catalog.warehouse", "file:///tmp/lab112/wh")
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


import time
for name, extra in [("plain", {}), ("merge", {"use-merge-append-for-streaming": "true"})]:
    spark.sql(f"""CREATE TABLE iceberg_catalog.db.st_{name} (timestamp TIMESTAMP, value BIGINT) USING iceberg
                  TBLPROPERTIES ('commit.manifest.min-count-to-merge'='3')""")
    q = (spark.readStream.format("rate").option("rowsPerSecond", 5).load()
         .writeStream.format("iceberg").options(**extra).outputMode("append")
         .trigger(processingTime="1 second")
         .option("checkpointLocation", f"/tmp/lab112/ck_{name}").toTable(f"iceberg_catalog.db.st_{name}"))
    time.sleep(14)
    q.stop()
    snaps = spark.sql(f"SELECT count(*) FROM iceberg_catalog.db.st_{name}.snapshots").first()[0]
    mans = spark.sql(f"SELECT count(*) FROM iceberg_catalog.db.st_{name}.manifests").first()[0]
    print(f"{name}: snapshots={snaps} manifests={mans}", flush=True)
