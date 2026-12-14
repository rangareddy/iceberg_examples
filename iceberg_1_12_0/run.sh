#!/bin/bash
# Usage: ./run.sh 02_hilbert.py
# Runs one example on a local Spark 4.1 with Iceberg 1.12.0, pulled with --packages. Every example
# uses the catalogs defined in iceberg-spark.conf, the same file the guide's PySpark shell uses.
#
# Setup, once (Python 3.11 or newer, Java 17):
#   python3.11 -m venv .venv && source .venv/bin/activate
#   pip install pyspark==4.1.4
set -e
cd "$(dirname "$0")"
# An older Spark in SPARK_HOME would win over the pip install, so ignore it.
unset SPARK_HOME
# The examples create their tables with plain CREATE TABLE, so start every run from empty folders.
rm -rf /tmp/iceberg_warehouse /tmp/iceberg_spark_catalog_warehouse /tmp/spark_warehouse /tmp/iceberg_checkpoints
PACKAGE=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0
spark-submit --master "local[2]" --conf spark.ui.enabled=false --packages "$PACKAGE" \
  --properties-file iceberg-spark.conf "$@" 2>&1 \
  | grep -v -E "WARN|INFO|SLF4J|^\{\"ts\"|^$|log4j|Setting default log|To adjust logging|^\s+at |Caused by|\.\.\. [0-9]+ more|^[0-9/]+ [0-9:]+ ERROR|^java\.io|^:: |^\s+(confs|found|\[|[|]|[0-9]+ artifacts)|downloading|^org.apache.iceberg#|^Ivy Default|^The jars for|modules in use|^\s*-{20,}|^\s*:: "
