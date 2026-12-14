#!/bin/bash
# Usage: ./run-rest.sh
# Starts the Iceberg REST fixture in a container, then runs 05_rest_purge.py twice against it
# (rest-catalog-purge off, then on) and 10_rest_unregister.py once. The container shares
# /tmp/iceberg_warehouse with the Spark examples, so both write to the same files.
# Needs Docker, plus the local Spark from run.sh.
set -e
unset SPARK_HOME
PACKAGE=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0
WAREHOUSE=/tmp/iceberg_warehouse
rm -rf "$WAREHOUSE" && mkdir -p "$WAREHOUSE" && chmod 777 "$WAREHOUSE"
docker rm -f iceberg-rest >/dev/null 2>&1 || true
docker run -d --rm --name iceberg-rest -p 8181:8181 -v "$WAREHOUSE":"$WAREHOUSE" \
  -e CATALOG_WAREHOUSE=file://"$WAREHOUSE" -e CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO \
  apache/iceberg-rest-fixture >/dev/null
for i in $(seq 1 30); do curl -sf http://localhost:8181/v1/config >/dev/null && break; sleep 2; done
run() { spark-submit --master "local[2]" --conf spark.ui.enabled=false --packages "$PACKAGE" "$@" 2>&1; }
for flag in off on; do
  run 05_rest_purge.py $flag | grep "^rest-catalog-purge"
done
echo "--- server log lines about the purge:"
docker logs iceberg-rest 2>&1 | grep -E "Manifests to delete|Dropped table"
echo "--- unregister:"
run 10_rest_unregister.py | grep -E "^(files|unregister|tables|rows)"
docker rm -f iceberg-rest >/dev/null
