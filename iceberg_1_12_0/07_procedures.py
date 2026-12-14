# Feature 6: sort_by, max-file-group-input-files and ignore_missing_files
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 07_procedures.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.procedures_db")
spark.sql("CREATE NAMESPACE IF NOT EXISTS spark_catalog.migration_db")

spark.sql("""
    CREATE TABLE iceberg_catalog.procedures_db.sales (id INT, region STRING)
    USING iceberg PARTITIONED BY (region)
""")
for i, region in enumerate(["east", "west", "north"]):
    spark.sql(f"INSERT INTO iceberg_catalog.procedures_db.sales VALUES ({i}, '{region}')")

print("manifests before:", spark.sql("SELECT count(*) FROM iceberg_catalog.procedures_db.sales.manifests").first()[0])
spark.sql("""
    CALL iceberg_catalog.system.rewrite_manifests(table => 'procedures_db.sales', sort_by => array('region'))
""").show()
print("manifests after:", spark.sql("SELECT count(*) FROM iceberg_catalog.procedures_db.sales.manifests").first()[0])

spark.sql("CREATE TABLE iceberg_catalog.procedures_db.small_files (id INT) USING iceberg")
for i in range(6):
    spark.sql(f"INSERT INTO iceberg_catalog.procedures_db.small_files VALUES ({i})")

print("files before:", spark.sql("SELECT count(*) FROM iceberg_catalog.procedures_db.small_files.files").first()[0])
spark.sql("""
    CALL iceberg_catalog.system.rewrite_data_files(
        table => 'procedures_db.small_files',
        options => map('min-input-files', '2', 'max-file-group-input-files', '2'))
""").show()
print("files after:", spark.sql("SELECT count(*) FROM iceberg_catalog.procedures_db.small_files.files").first()[0])

import shutil

spark.sql("""
    CREATE TABLE spark_catalog.migration_db.orders_parquet (order_id INT, region_id INT)
    USING parquet PARTITIONED BY (region_id)
""")
spark.sql("INSERT INTO spark_catalog.migration_db.orders_parquet VALUES (1, 1), (2, 2)")

# The storage behind one partition disappears
shutil.rmtree("/tmp/spark_warehouse/migration_db.db/orders_parquet/region_id=2")

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("""
        CALL spark_catalog.system.snapshot(
            source_table => 'migration_db.orders_parquet', table => 'migration_db.orders_snapshot')
    """)
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])

spark.sql("""
    CALL spark_catalog.system.snapshot(
        source_table => 'migration_db.orders_parquet', table => 'migration_db.orders_snapshot_ok',
        ignore_missing_files => true)
""").show()
print("rows in the snapshot:", spark.sql("SELECT count(*) FROM spark_catalog.migration_db.orders_snapshot_ok").first()[0])
