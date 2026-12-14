# Upgrade runbook: the two ways out for PDWR tables, and the detection query
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 10_pdwr_paths.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.pdwr_db")

def delete_files(table):
    return [tuple(r) for r in spark.sql(
        f"SELECT file_format, record_count FROM iceberg_catalog.pdwr_db.{table}.delete_files").collect()]

# Option A: a v2 table with deletes moves to v3, and the deletes are rewritten as a deletion vector
spark.sql("""
    CREATE TABLE iceberg_catalog.pdwr_db.trips_upgrade (id INT) USING iceberg
    TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')
""")
spark.range(10).selectExpr("cast(id AS INT) AS id").coalesce(1).writeTo("iceberg_catalog.pdwr_db.trips_upgrade").append()
spark.sql("DELETE FROM iceberg_catalog.pdwr_db.trips_upgrade WHERE id IN (1, 2, 3)")
print("A. delete files on v2:", delete_files("trips_upgrade"))

spark.sql("ALTER TABLE iceberg_catalog.pdwr_db.trips_upgrade SET TBLPROPERTIES ('format-version' = '3')")
print("A. plain call, rewritten:",
      spark.sql("CALL iceberg_catalog.system.rewrite_position_delete_files(table => 'pdwr_db.trips_upgrade')").first()[0])
res = spark.sql("""
    CALL iceberg_catalog.system.rewrite_position_delete_files(
        table => 'pdwr_db.trips_upgrade', options => map('rewrite-all', 'true'))
""").first()
print("A. rewrite-all, rewritten and added:", res[0], res[1])
print("A. delete files on v3:", delete_files("trips_upgrade"), "| rows:", spark.table("iceberg_catalog.pdwr_db.trips_upgrade").count())

# Option B: stay on v2 and compact the data files, with and without remove-dangling-deletes
for name, options in [("trips_compact", "'delete-file-threshold', '1'"),
                      ("trips_compact_clean", "'delete-file-threshold', '1', 'remove-dangling-deletes', 'true'")]:
    spark.sql(f"""
        CREATE TABLE iceberg_catalog.pdwr_db.{name} (id INT) USING iceberg
        TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')
    """)
    for low, high in [(0, 500), (500, 1000)]:
        (spark.range(low, high).selectExpr("cast(id AS INT) AS id")
            .coalesce(1).writeTo(f"iceberg_catalog.pdwr_db.{name}").append())
    spark.sql(f"DELETE FROM iceberg_catalog.pdwr_db.{name} WHERE id < 10")
    r = spark.sql(f"""
        CALL iceberg_catalog.system.rewrite_data_files(table => 'pdwr_db.{name}', options => map({options}))
    """).first().asDict()
    print(f"B. {name}: rewritten data files={r['rewritten_data_files_count']}, "
          f"removed delete files={r['removed_delete_files_count']}, "
          f"delete_files left={delete_files(name)}, rows={spark.table(f'iceberg_catalog.pdwr_db.{name}').count()}")

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("ALTER TABLE iceberg_catalog.pdwr_db.trips_upgrade SET TBLPROPERTIES ('format-version' = '2')")
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])

spark.sql("""
    SELECT COUNT(*) AS pdwr_delete_rows
    FROM iceberg_catalog.pdwr_db.trips_compact.position_deletes
    WHERE row IS NOT NULL
""").show()
