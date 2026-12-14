#!/bin/bash
# Usage: ./run-rest.sh
# Starts the Iceberg REST fixture in a container, then runs 05_rest_purge.py twice against it
# (rest-catalog-purge off, then on) and prints the server's log lines about the purge.
set -e
IMAGE="${IMAGE:-rangareddy1988/ranga-spark4:1.0.0}"
PACKAGE=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0
IVY="${IVY_CACHE:-$HOME/.cache/iceberg-ivy}"; mkdir -p "$IVY"
WH="$(mktemp -d)"; chmod 777 "$WH"
docker network create icebergnet >/dev/null 2>&1 || true
docker rm -f rest >/dev/null 2>&1 || true
docker run -d --rm --name rest --network icebergnet -v "$WH":/tmp/restwh \
  -e CATALOG_WAREHOUSE=file:///tmp/restwh -e CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO \
  apache/iceberg-rest-fixture >/dev/null
sleep 12
for flag in off on; do
  docker run --rm --network icebergnet --entrypoint bash -v "$PWD":/work -v "$IVY":/ivy -v "$WH":/tmp/restwh -w /tmp "$IMAGE" -c "
    spark-submit --master local[2] --conf spark.eventLog.enabled=false \
      --conf spark.jars.ivy=/ivy --packages $PACKAGE /work/05_rest_purge.py $flag" 2>&1 | grep "^rest-catalog-purge"
done
echo "--- server log lines about the purge:"
docker logs rest 2>&1 | grep -E "Manifests to delete|Dropped table"
docker rm -f rest >/dev/null; docker network rm icebergnet >/dev/null
