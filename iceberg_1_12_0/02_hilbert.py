# Feature 2: Hilbert clustering next to Z-order, and a benchmark
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 02_hilbert.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.hilbert_db")

def load(table):
    spark.sql(f"""
        CREATE TABLE iceberg_catalog.hilbert_db.{table} (
            event_id INT, device_id STRING, event_ts TIMESTAMP, status STRING)
        USING iceberg
    """)
    for batch in [
        "(1, 'dev_101', TIMESTAMP '2026-12-14 10:00:00', 'OK'), (2, 'dev_105', TIMESTAMP '2026-12-14 10:15:00', 'WARN')",
        "(3, 'dev_102', TIMESTAMP '2026-12-14 10:05:00', 'OK'), (4, 'dev_101', TIMESTAMP '2026-12-14 10:30:00', 'ERROR')",
        "(5, 'dev_103', TIMESTAMP '2026-12-14 10:10:00', 'OK'), (6, 'dev_102', TIMESTAMP '2026-12-14 10:20:00', 'OK')"]:
        spark.sql(f"INSERT INTO iceberg_catalog.hilbert_db.{table} VALUES {batch}")

load("events_zorder")

spark.sql("""
    CALL iceberg_catalog.system.rewrite_data_files(
        table => 'hilbert_db.events_zorder', strategy => 'sort',
        sort_order => 'zorder(device_id, event_ts)')
""").show()

load("events_hilbert")          # the function from the previous example

spark.sql("""
    CALL iceberg_catalog.system.rewrite_data_files(
        table => 'hilbert_db.events_hilbert', strategy => 'sort',
        sort_order => 'hilbert(device_id, event_ts)')
""").show()

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("""
        CALL iceberg_catalog.system.rewrite_data_files(
            table => 'hilbert_db.events_hilbert', strategy => 'sort',
            sort_order => 'zorder(device_id), hilbert(event_ts)')
    """)
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("""
        CALL iceberg_catalog.system.rewrite_data_files(
            table => 'hilbert_db.events_hilbert', strategy => 'sort',
            sort_order => 'hilbert(device_id, event_ts)', options => map('max-output-size', '1000'))
    """)
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])

base = spark.range(400000).selectExpr(
    "cast(rand(1) * 1000 AS INT) AS device_id",
    "timestamp_seconds(1700000000 + cast(rand(2) * 1000000 AS BIGINT)) AS event_ts",
    "uuid() AS payload").cache()

def create(table):
    spark.sql(f"""
        CREATE TABLE iceberg_catalog.hilbert_db.{table} (device_id INT, event_ts TIMESTAMP, payload STRING)
        USING iceberg
        TBLPROPERTIES ('write.target-file-size-bytes' = '1048576')
    """)
    base.repartition(15).writeTo(f"iceberg_catalog.hilbert_db.{table}").append()

def files_that_can_match(table):
    row = spark.sql(f"""
        SELECT count(*) AS files,
               sum(CASE WHEN readable_metrics.device_id.upper_bound >= 100
                         AND readable_metrics.device_id.lower_bound <= 119
                         AND readable_metrics.event_ts.upper_bound >= timestamp_seconds(1700300000)
                         AND readable_metrics.event_ts.lower_bound <= timestamp_seconds(1700400000)
                        THEN 1 ELSE 0 END) AS files_that_can_match
        FROM iceberg_catalog.hilbert_db.{table}.files
    """).first()
    return row.files, row.files_that_can_match

for table, sort_order in [("readings_unsorted", None),
                          ("readings_zorder", "zorder(device_id, event_ts)"),
                          ("readings_hilbert", "hilbert(device_id, event_ts)")]:
    create(table)
    if sort_order:
        spark.sql(f"""
            CALL iceberg_catalog.system.rewrite_data_files(
                table => 'hilbert_db.{table}', strategy => 'sort', sort_order => '{sort_order}')
        """)
    files, matching = files_that_can_match(table)
    print(f"{table:<18} files={files:<3} files that can match={matching}")
