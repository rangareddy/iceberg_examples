# Apache Iceberg 1.12.0 examples

The code from the [Apache Iceberg 1.12.0 upgrade guide](https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/),
one file per feature. Each file is generated from the guide's own code blocks, so what you read in the
guide is what runs here. Every example uses one PySpark session that is configured by
`iceberg-spark.conf`, and none of them builds its own `SparkSession`.

Tested on Spark 4.1.4 (`pip install pyspark==4.1.4`) with
`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`. Any Spark 4.1 release works.

## Set up

You need Java 17 and Python 3.11 or newer.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install pyspark==4.1.4
unset SPARK_HOME   # an older Spark in SPARK_HOME would win over the pip install
```

## Run an example

```bash
git clone https://github.com/rangareddy/iceberg_examples.git
cd iceberg_examples/iceberg_1_12_0
./run.sh 02_hilbert.py
```

`run.sh` calls `spark-submit` with `--packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`
and `--properties-file iceberg-spark.conf`, so the first run downloads the Iceberg runtime from Maven
Central. It deletes the folders under `/tmp` that the examples write to, because they create their
tables with plain `CREATE TABLE`.

To work in the PySpark shell, as the guide does, start it with the same file and paste any example:

```bash
pyspark --master "local[2]" \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
  --properties-file iceberg-spark.conf
```

## The catalogs in `iceberg-spark.conf`

| Catalog | Used by |
|:--|:--|
| `iceberg_catalog` | A local Hadoop catalog under `/tmp/iceberg_warehouse`, for most examples |
| `spark_catalog` | Backed by Iceberg, for the `snapshot` procedure |
| `rest_catalog` | A REST server on `localhost:8181`, purge delegation off |
| `rest_purge_catalog` | The same REST server, purge delegation on |

## Examples

Each namespace is named for its feature.

| File | Feature | Namespace |
|:--|:--|:--|
| `01_geospatial.py` | `geometry` and `geography` on a v3 table, and the missing spatial predicates | `geospatial_db` |
| `02_hilbert.py` | Hilbert clustering next to Z-order, with a benchmark | `hilbert_db` |
| `03_delete_files.py` | Delete files on v2 (Parquet) and v3 (Puffin deletion vector) | `delete_files_db` |
| `04_variant.py` | A Variant column on a v3 table, the failed read on a shredded table that doesn't project it, and a mixed-types fixture | `variant_db` |
| `05_rest_purge.py` | `DROP TABLE PURGE` delegated to a REST catalog | `rest_db` |
| `06_rest_unregister.py` | The REST unregister endpoint, then `register_table` | `rest_db` |
| `07_procedures.py` | `sort_by`, `max-file-group-input-files`, `ignore_missing_files` | `procedures_db`, `spark_catalog.migration_db` |
| `08_streaming_merge_append.py` | Merge-append for Structured Streaming writes | `streaming_db` |
| `09_format_v4.py` | `format-version` 4 is accepted but not usable | `format_v4_db` |
| `10_pdwr_paths.py` | The two ways out for tables with position deletes, and the detection query | `pdwr_db` |

Some statements fail on purpose, such as mixing Z-order and Hilbert in one sort order. In these files
they are wrapped so the run continues and prints the first line of the error. In the PySpark shell you
see the full traceback, which is what the guide shows.

## The REST examples

`./run-rest.sh` starts `apache/iceberg-rest-fixture` in Docker on port 8181, shares
`/tmp/iceberg_warehouse` with it, runs `05_rest_purge.py` and `06_rest_unregister.py`, prints the
server's log lines about the purge, and stops the container. The fixture does not serve the new
function endpoints, so those are not run.

## Reference files, not run

These need Flink, Kafka or Kafka Connect, which this setup does not have.

| File | Feature |
|:--|:--|
| `flink/ConvertEqualityDeletesExample.java` | The experimental `ConvertEqualityDeletes` maintenance task |
| `flink/views.sql` | Iceberg views in Flink SQL |
| `kafka_connect/iceberg-sink.json` | A Kafka Connect sink with the commit-failure setting |
