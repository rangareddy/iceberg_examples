# Feature 4: a Variant column on a v3 table, and the shredded read failure
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 04_variant.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.variant_db")

spark.sql("""
    CREATE TABLE iceberg_catalog.variant_db.sensor_events (id INT, payload VARIANT)
    USING iceberg
    TBLPROPERTIES ('format-version' = '3')
""")
spark.sql("""
    INSERT INTO iceberg_catalog.variant_db.sensor_events VALUES
        (1, parse_json('{"device": "dev_101", "temp": 21.5, "tags": ["indoor", "lab"]}')),
        (2, parse_json('{"device": "dev_102", "temp": 19, "battery": {"level": 87}}')),
        (3, parse_json('{"device": "dev_103", "temp": "n/a"}'))
""")

spark.sql("""
    SELECT id,
           variant_get(payload, '$.device', 'string')      AS device,
           try_variant_get(payload, '$.temp', 'double')     AS temp,
           variant_get(payload, '$.battery.level', 'int')   AS battery
    FROM iceberg_catalog.variant_db.sensor_events
    ORDER BY id
""").show()

spark.sql("""
    SELECT id, payload:device::string AS device, payload:tags[0]::string AS first_tag
    FROM iceberg_catalog.variant_db.sensor_events
    ORDER BY id
""").show()

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("""
        CREATE TABLE iceberg_catalog.variant_db.sensor_events_format_v2 (id INT, payload VARIANT)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
    """)
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])

spark.sql("""
    CREATE TABLE iceberg_catalog.variant_db.sensor_events_shredded (id INT, payload VARIANT)
    USING iceberg
    TBLPROPERTIES ('format-version' = '3', 'write.parquet.shred-variants' = 'true')
""")
spark.sql("""
    INSERT INTO iceberg_catalog.variant_db.sensor_events_shredded VALUES
        (1, parse_json('{"device": "dev_101", "temp": 21.5}')),
        (2, parse_json('{"device": "dev_102", "temp": 19.0}'))
""")

# Projecting the Variant column works
spark.sql("""
    SELECT id, variant_get(payload, '$.device', 'string') AS device
    FROM iceberg_catalog.variant_db.sensor_events_shredded ORDER BY id
""").show()

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("SELECT id FROM iceberg_catalog.variant_db.sensor_events_shredded ORDER BY id").show()
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])

spark.conf.set("spark.sql.iceberg.vectorization.enabled", "false")
spark.sql("SELECT id FROM iceberg_catalog.variant_db.sensor_events_shredded ORDER BY id").show()
spark.conf.set("spark.sql.iceberg.vectorization.enabled", "true")

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.variant_db")

spark.sql("""
    CREATE TABLE iceberg_catalog.variant_db.variant_events (id INT, payload VARIANT)
    USING iceberg
    TBLPROPERTIES ('format-version' = '3', 'write.parquet.shred-variants' = 'true')
""")

spark.sql("""
    INSERT INTO iceberg_catalog.variant_db.variant_events VALUES
        (1, parse_json('{"device": "a", "reading": 7, "tag": "x", "meta": {"site": "north"}}')),
        (2, parse_json('{"device": "b", "reading": 7.5, "tag": 42, "meta": {"site": "south"}}')),
        (3, parse_json('{"device": "c", "reading": null, "tag": "z", "meta": null}'))
""")

spark.sql("""
    SELECT id,
           variant_get(payload, '$.device', 'string')       AS device,
           try_variant_get(payload, '$.reading', 'double')   AS reading,
           try_variant_get(payload, '$.tag', 'string')       AS tag,
           try_variant_get(payload, '$.meta.site', 'string') AS site
    FROM iceberg_catalog.variant_db.variant_events
    ORDER BY id
""").show()
