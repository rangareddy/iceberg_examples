# Feature 1: geometry and geography types on Spark 4.1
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


attempt("geometry column, geospatial setting off",
        "CREATE TABLE iceberg_catalog.db.g0 (id INT, g GEOMETRY(4326)) USING iceberg TBLPROPERTIES ('format-version'='3')")

spark.sql("SET spark.sql.geospatial.enabled=true")
attempt("geometry column on a v2 table",
        "CREATE TABLE iceberg_catalog.db.g1 (id INT, g GEOMETRY(4326)) USING iceberg TBLPROPERTIES ('format-version'='2')")

spark.sql("""CREATE TABLE iceberg_catalog.db.geo (id INT, g GEOMETRY(4326), h GEOGRAPHY(4326)) USING iceberg
             TBLPROPERTIES ('format-version'='3')""")
spark.sql("DESCRIBE iceberg_catalog.db.geo").show(truncate=False)
print("table format-version:", spark.sql("SHOW TBLPROPERTIES iceberg_catalog.db.geo ('format-version')").first()[1])
