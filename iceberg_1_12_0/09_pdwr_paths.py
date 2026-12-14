# Upgrade checklist 2: the two ways out for tables with position deletes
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


def delete_files(t):
    return [tuple(r) for r in spark.sql(f"SELECT file_format, record_count FROM iceberg_catalog.db.{t}.delete_files").collect()]

# Option A: v2 table with deletes, upgrade to v3, rewrite as a deletion vector
spark.sql("""CREATE TABLE iceberg_catalog.db.a (id INT) USING iceberg TBLPROPERTIES
             ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
spark.range(10).selectExpr("cast(id as int)").coalesce(1).writeTo("iceberg_catalog.db.a").append()
spark.sql("DELETE FROM iceberg_catalog.db.a WHERE id IN (1, 2, 3)")
print("A before upgrade:", delete_files("a"))
spark.sql("ALTER TABLE iceberg_catalog.db.a SET TBLPROPERTIES ('format-version'='3')")
r = spark.sql("CALL iceberg_catalog.system.rewrite_position_delete_files(table => 'db.a')").first()
print("A plain call, rewritten delete files:", r[0])
r = spark.sql("""CALL iceberg_catalog.system.rewrite_position_delete_files(table => 'db.a',
                 options => map('rewrite-all', 'true'))""").first()
print("A rewrite-all, rewritten delete files:", r[0], "added:", r[1])
print("A after:", delete_files("a"), "rows:", spark.table("iceberg_catalog.db.a").count())
attempt("downgrade v3 to v2", "ALTER TABLE iceberg_catalog.db.a SET TBLPROPERTIES ('format-version'='2')")

# Option B: stay on v2 and compact
spark.sql("""CREATE TABLE iceberg_catalog.db.b (id INT) USING iceberg TBLPROPERTIES
             ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
spark.range(500).selectExpr("cast(id as int)").coalesce(1).writeTo("iceberg_catalog.db.b").append()
spark.range(500, 1000).selectExpr("cast(id as int)").coalesce(1).writeTo("iceberg_catalog.db.b").append()
spark.sql("DELETE FROM iceberg_catalog.db.b WHERE id < 10")
print("B before:", delete_files("b"), "rows:", spark.table("iceberg_catalog.db.b").count())
r = spark.sql("""CALL iceberg_catalog.system.rewrite_data_files(table => 'db.b',
                 options => map('delete-file-threshold', '1'))""").first()
print("B compaction without remove-dangling-deletes, rewritten data files:", r[0],
      "delete_files:", delete_files("b"))

spark.sql("""CREATE TABLE iceberg_catalog.db.b2 (id INT) USING iceberg TBLPROPERTIES
             ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
spark.range(500).selectExpr("cast(id as int)").coalesce(1).writeTo("iceberg_catalog.db.b2").append()
spark.range(500, 1000).selectExpr("cast(id as int)").coalesce(1).writeTo("iceberg_catalog.db.b2").append()
spark.sql("DELETE FROM iceberg_catalog.db.b2 WHERE id < 10")
res = spark.sql("""CALL iceberg_catalog.system.rewrite_data_files(table => 'db.b2',
                 options => map('delete-file-threshold', '1', 'remove-dangling-deletes', 'true'))""")
print("B2 with remove-dangling-deletes:", res.first().asDict())
print("B2 delete_files:", delete_files("b2"), "rows:", spark.table("iceberg_catalog.db.b2").count())

# How to find affected tables
spark.sql("SELECT count(*) AS delete_rows, count(row) AS rows_with_row_data FROM iceberg_catalog.db.b.position_deletes").show()
