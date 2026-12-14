# Apache Iceberg 1.12.0 examples

One PySpark example per feature in the
[Apache Iceberg 1.12.0 upgrade guide](https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/).
Each example creates its own tables and prints its results. All data goes under
`file:///tmp/iceberg_warehouse`.

Tested on a local Spark 4.1.4 (`pip install pyspark==4.1.4`) with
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

`run.sh` calls `spark-submit` with `--packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`,
so the first run downloads the Iceberg runtime from Maven Central.

## Examples

| File | Feature |
|:--|:--|
| `01_geospatial.py` | `geometry` and `geography` types on a v3 table, and the two errors on the way |
| `02_hilbert.py` | Hilbert clustering next to Z-order, with the files-that-can-match count |
| `03_delete_files.py` | Delete files on v2 (Parquet) and v3 (Puffin deletion vector) |
| `04_variant.py` | A Variant column on a v3 table |
| `05_rest_purge.py` | `DROP TABLE PURGE` delegated to a REST catalog (run with `./run-rest.sh`) |
| `10_rest_unregister.py` | The REST unregister endpoint, then `register_table` to bring the table back (run with `./run-rest.sh`) |
| `06_procedures.py` | `sort_by`, `max-file-group-input-files` and `ignore_missing_files` |
| `07_streaming_merge_append.py` | Merge-append for Structured Streaming writes |
| `08_format_v4.py` | `format-version` 4 is accepted but unsupported |
| `09_pdwr_paths.py` | The two ways out for tables with position deletes |

## The REST examples

`./run-rest.sh` starts the `apache/iceberg-rest-fixture` container (Docker is needed for this
one) on port 8181 and shares `/tmp/iceberg_warehouse` with it. It runs `05_rest_purge.py` twice
(`rest-catalog-purge` off, then on), prints the server's log lines about the purge, then runs
`10_rest_unregister.py`. The fixture does not serve the new function endpoints, so those are not run.

## Reference files, not run

These need Flink, Kafka or Kafka Connect, which this setup does not have.

| File | Feature |
|:--|:--|
| `flink/ConvertEqualityDeletesExample.java` | The experimental `ConvertEqualityDeletes` maintenance task |
| `flink/views.sql` | Iceberg views in Flink SQL |
| `kafka_connect/iceberg-sink.json` | A Kafka Connect sink with the commit-failure setting |
