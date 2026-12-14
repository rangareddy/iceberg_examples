# Feature 5: the REST unregister endpoint, then register_table. Run with ./run-rest.sh
# Part of the Apache Iceberg 1.12.0 upgrade guide: https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/
# Run it with ./run-rest.sh, which starts the REST server first, or paste it into the PySpark shell once that server is up.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()   # the PySpark shell already provides `spark`
spark.sparkContext.setLogLevel("ERROR")

# The REST namespace is created in the REST catalog, not in Step 3 of the guide.
spark.sql("CREATE NAMESPACE IF NOT EXISTS rest_catalog.rest_db")

import json, os, urllib.request

spark.sql("CREATE TABLE rest_catalog.rest_db.account_events (id INT) USING iceberg")
spark.sql("INSERT INTO rest_catalog.rest_db.account_events VALUES (1), (2), (3)")
files = lambda: sum(len(f) for _, _, f in os.walk("/tmp/iceberg_warehouse/rest_db/account_events"))
print("files before unregister:", files())

request = urllib.request.Request(
    "http://localhost:8181/v1/namespaces/rest_db/tables/account_events/unregister", method="POST")
response = urllib.request.urlopen(request)
body = json.load(response)
print("unregister status:", response.status)
print("files after unregister:", files())

print("--- tables in the catalog after unregister")
spark.sql("SHOW TABLES IN rest_catalog.rest_db").show()

# The files are still there, so the table can be registered again from its last metadata file
spark.sql(f"""
    CALL rest_catalog.system.register_table(
        table => 'rest_db.account_events', metadata_file => '{body["metadata-location"]}')
""").show(truncate=False)
print("rows after register_table:", spark.sql("SELECT count(*) FROM rest_catalog.rest_db.account_events").first()[0])
