#!/bin/bash
# Usage: ./run.sh 02_hilbert.py
# Runs one example on the data lake image (Spark 4.1.3, Java 17, Python 3.10) with Iceberg 1.12.0,
# pulled with --packages. The image defaults to a Hive metastore and s3a://warehouse, so the
# examples use local files. spark.jars.ivy points Ivy at a folder that exists: the image's own
# Ivy settings point at a path that does not, and --packages fails without this.
set -e
SCRIPT="$1"
IMAGE="${IMAGE:-rangareddy1988/ranga-spark4:1.0.0}"
PACKAGE=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0
IVY="${IVY_CACHE:-$HOME/.cache/iceberg-ivy}"; mkdir -p "$IVY"
docker run --rm --entrypoint bash -v "$PWD":/work -v "$IVY":/ivy -w /tmp "$IMAGE" -c "
  spark-submit --master local[2] --conf spark.eventLog.enabled=false \
    --conf spark.jars.ivy=/ivy --packages $PACKAGE /work/$SCRIPT" 2>&1 \
  | grep -v -E "WARN|INFO|SLF4J|^\{\"ts\"|^$|log4j|Setting default log|To adjust logging|^\s+at |Caused by|\.\.\. [0-9]+ more|^[0-9/]+ [0-9:]+ ERROR|^java\.io|^:: |^\s+(confs|found|\[|[|]|[0-9]+ artifacts)|downloading|^org.apache.iceberg#|^Ivy Default|^The jars for|modules in use|^\s*-{20,}|^\s*:: "
