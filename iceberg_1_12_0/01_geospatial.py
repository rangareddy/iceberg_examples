# Feature 1: geometry and geography types on a v3 table
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run.sh 01_geospatial.py, or paste it into the PySpark shell from Step 2 of the guide.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# Step 3 of the guide creates every namespace once; this line makes the file runnable on its own.
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.geospatial_db")

spark.sql("SET spark.sql.geospatial.enabled=true")

# Create the Iceberg v3 table
spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg_catalog.geospatial_db.city_locations (
        id INT,
        g GEOMETRY(4326),
        h GEOGRAPHY(4326)
    )
    USING iceberg
    TBLPROPERTIES ('format-version'='3')
""")

# Insert 3 records using WKB hex (lon/lat in EPSG:4326)
# 1: Bengaluru POINT(77.5946 12.9716)
# 2: Mysuru    POINT(76.6394 12.2958)
# 3: Chennai   POINT(80.2707 13.0827)
spark.sql("""
    INSERT INTO iceberg_catalog.geospatial_db.city_locations VALUES
        (
            1,
            ST_SetSrid(ST_GeomFromWKB(X'0101000000E78C28ED0D6653405396218E75F12940'), 4326),
            ST_GeogFromWKB(X'0101000000E78C28ED0D6653405396218E75F12940')
        ),
        (
            2,
            ST_SetSrid(ST_GeomFromWKB(X'0101000000FE43FAEDEB2853404850FC1873972840'), 4326),
            ST_GeogFromWKB(X'0101000000FE43FAEDEB2853404850FC1873972840')
        ),
        (
            3,
            ST_SetSrid(ST_GeomFromWKB(X'0101000000BEC117265311544027C286A7572A2A40'), 4326),
            ST_GeogFromWKB(X'0101000000BEC117265311544027C286A7572A2A40')
        )
""")

# Query the data
spark.sql("""
    SELECT 
        id,
        ST_Srid(g) AS geom_srid,
        hex(ST_AsBinary(g)) AS geom_wkb_hex,
        ST_Srid(h) AS geog_srid,
        hex(ST_AsBinary(h)) AS geog_wkb_hex
    FROM iceberg_catalog.geospatial_db.city_locations
    WHERE ST_Srid(g) = 4326
      AND ST_AsBinary(g) IN (
          X'0101000000E78C28ED0D6653405396218E75F12940',
          X'0101000000FE43FAEDEB2853404850FC1873972840'
      )
    ORDER BY id
""").show(truncate=False)

# This statement fails on purpose. In the PySpark shell you see the full traceback.
try:
    spark.sql("SELECT ST_Contains(g, g) FROM iceberg_catalog.geospatial_db.city_locations")
except Exception as e:
    java = getattr(e, "java_exception", None)
    lines = (java.getMessage() if java else str(e)).strip().splitlines()
    print('expected error:', ' | '.join(l.strip() for l in lines[:2])[:300])
