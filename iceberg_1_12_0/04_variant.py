# Feature 4: Variant on a v3 table
# Verified on the rangareddy1988/ranga-spark4:1.0.0 image (Spark 4.1.3) with Iceberg 1.12.0. Run with ./run.sh 04_variant.py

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


spark.sql("CREATE TABLE iceberg_catalog.db.v (id INT, d VARIANT) USING iceberg TBLPROPERTIES ('format-version'='3')")
spark.sql("""INSERT INTO iceberg_catalog.db.v SELECT 1, parse_json('{"a":1,"b":"x"}')""")
spark.sql("""INSERT INTO iceberg_catalog.db.v SELECT 2, parse_json('{"a":2.5,"b":"y"}')""")
spark.sql("""SELECT id, variant_get(d, '$.a', 'double') AS a, variant_get(d, '$.b', 'string') AS b
             FROM iceberg_catalog.db.v ORDER BY id""").show()
attempt("variant column on a v2 table",
        "CREATE TABLE iceberg_catalog.db.v2t (id INT, d VARIANT) USING iceberg TBLPROPERTIES ('format-version'='2')")
