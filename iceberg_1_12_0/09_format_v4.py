# Feature 10: format-version 4 is accepted but not usable
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 09_format_v4.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.format_v4_db")

spark.sql("""
    CREATE TABLE iceberg_catalog.format_v4_db.sample_table (id INT)
    USING iceberg
    TBLPROPERTIES ('format-version' = '4')
""")
spark.sql("SHOW TBLPROPERTIES iceberg_catalog.format_v4_db.sample_table ('format-version')").show(truncate=False)
