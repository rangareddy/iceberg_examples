# Feature 7: merge-append for Structured Streaming writes
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 08_streaming_merge_append.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.streaming_db")

import time

def run(name, options):
    spark.sql(f"""
        CREATE TABLE iceberg_catalog.streaming_db.events_{name} (timestamp TIMESTAMP, value BIGINT)
        USING iceberg
        TBLPROPERTIES ('commit.manifest.min-count-to-merge' = '3')
    """)
    query = (spark.readStream.format("rate").option("rowsPerSecond", 5).load()
        .writeStream.format("iceberg").options(**options)
        .outputMode("append").trigger(processingTime="1 second")
        .option("checkpointLocation", f"/tmp/checkpoints/{name}")
        .toTable(f"iceberg_catalog.streaming_db.events_{name}"))
    time.sleep(14)
    query.stop()
    batches = [p["durationMs"]["addBatch"] for p in query.recentProgress if "addBatch" in p.get("durationMs", {})]
    snapshots = spark.sql(f"SELECT count(*) FROM iceberg_catalog.streaming_db.events_{name}.snapshots").first()[0]
    manifests = spark.sql(f"SELECT count(*) FROM iceberg_catalog.streaming_db.events_{name}.manifests").first()[0]
    print(f"{name}: snapshots={snapshots} manifests={manifests} average addBatch={sum(batches) / max(1, len(batches)):.0f} ms")

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.streaming_db")
run("fast_append", {})
run("merge_append", {"use-merge-append-for-streaming": "true"})
