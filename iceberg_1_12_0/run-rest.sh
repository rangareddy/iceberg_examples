#!/bin/bash
# Usage: ./run-rest.sh
# Starts the Iceberg REST fixture in a container, runs 05_rest_purge.py and 06_rest_unregister.py
# against it, prints the server's log lines about the purge, and stops the container.
# Needs Docker, plus the local Spark from run.sh. The container shares /tmp/iceberg_warehouse with Spark.
set -e
cd "$(dirname "$0")"
unset SPARK_HOME
PACKAGE=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0
rm -rf /tmp/iceberg_warehouse /tmp/spark_warehouse
mkdir -p /tmp/iceberg_warehouse && chmod 777 /tmp/iceberg_warehouse
docker rm -f iceberg-rest >/dev/null 2>&1 || true
docker run -d --rm --name iceberg-rest -p 8181:8181 -v /tmp/iceberg_warehouse:/tmp/iceberg_warehouse \
  -e CATALOG_WAREHOUSE=file:///tmp/iceberg_warehouse -e CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO \
  apache/iceberg-rest-fixture >/dev/null
trap 'docker rm -f iceberg-rest >/dev/null 2>&1 || true' EXIT
for i in $(seq 1 30); do curl -sf http://localhost:8181/v1/config >/dev/null && break; sleep 2; done
run() { spark-submit --master "local[2]" --conf spark.ui.enabled=false --packages "$PACKAGE" \
  --properties-file iceberg-spark.conf "$1" 2>&1 | grep -E "$2"; }
echo "--- purge delegation"
run 05_rest_purge.py "^rest_"
echo "--- server log lines about the purge"
docker logs iceberg-rest 2>&1 | grep -E "Manifests to delete|Dropped table" | sed 's/^\[[^]]*\] //'
echo "--- unregister"
run 06_rest_unregister.py "^(files|unregister|rows)|snapshot_id|^\|[0-9]+"
