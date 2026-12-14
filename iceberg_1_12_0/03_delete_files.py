# Feature 3: delete files on v2 and v3, what the Flink converter writes
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 03_delete_files.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.delete_files_db")

for v in ("2", "3"):
    spark.sql(f"""
        CREATE TABLE iceberg_catalog.delete_files_db.orders_v{v} (id INT, amount DOUBLE)
        USING iceberg
        TBLPROPERTIES ('format-version' = '{v}', 'write.delete.mode' = 'merge-on-read')
    """)
    (spark.range(1000).selectExpr("cast(id AS INT) AS id", "id * 1.5 AS amount")
        .coalesce(1).writeTo(f"iceberg_catalog.delete_files_db.orders_v{v}").append())
    spark.sql(f"DELETE FROM iceberg_catalog.delete_files_db.orders_v{v} WHERE id < 10")
    print(f"--- format v{v}")
    spark.sql(f"""
        SELECT content, file_format, record_count
        FROM iceberg_catalog.delete_files_db.orders_v{v}.delete_files
    """).show()

print("--- v3: where the deletion vector sits inside its Puffin file")
spark.sql("""
    SELECT content_offset, content_size_in_bytes
    FROM iceberg_catalog.delete_files_db.orders_v3.position_deletes
    LIMIT 3
""").show()

spark.sql("SELECT count(*) AS delete_files FROM iceberg_catalog.delete_files_db.orders_v2.delete_files").show()
