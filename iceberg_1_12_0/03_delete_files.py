# Feature 3 (the part Spark can show): delete files on v2 and v3, before any conversion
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


for v in ("2", "3"):
    spark.sql(f"""CREATE TABLE iceberg_catalog.db.d{v} (id INT) USING iceberg TBLPROPERTIES
                 ('format-version'='{v}', 'write.delete.mode'='merge-on-read')""")
    spark.range(1000).selectExpr("cast(id as int)").coalesce(1).writeTo(f"iceberg_catalog.db.d{v}").append()
    spark.sql(f"DELETE FROM iceberg_catalog.db.d{v} WHERE id < 10")
    print(f"v{v} delete_files:")
    spark.sql(f"SELECT count(*) AS delete_files FROM iceberg_catalog.db.d{v}.delete_files").show()
    spark.sql(f"SELECT file_format, record_count FROM iceberg_catalog.db.d{v}.delete_files").show()
    spark.sql(f"SELECT count(*) AS delete_rows, count(row) AS rows_with_row_data FROM iceberg_catalog.db.d{v}.position_deletes").show()
spark.sql("SELECT content_offset, content_size_in_bytes FROM iceberg_catalog.db.d3.position_deletes").show()
