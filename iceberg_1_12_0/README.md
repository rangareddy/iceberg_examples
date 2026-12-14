# Apache Iceberg 1.12.0 examples

One PySpark example per feature in the
[Apache Iceberg 1.12.0 upgrade guide](https://rangareddy.github.io/ApacheIceberg1120UpgradeGuide/).
Each example creates its own tables and prints its results.

Tested on the `rangareddy1988/ranga-spark4:1.0.0` image (Spark 4.1.3, Java 17, Python 3.10) with
`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`.

## Run an example

You need Docker and an internet connection.

```bash
git clone https://github.com/rangareddy/iceberg_examples.git
cd iceberg_examples/iceberg_1_12_0
./run.sh 02_hilbert.py
```

`run.sh` starts the image, pulls the Iceberg runtime with `--packages` and calls `spark-submit`
on the file you name. The Iceberg runtime is cached in `~/.cache/iceberg-ivy`, so later runs
start faster. Set `IVY_CACHE` to use another folder.

The image defaults to a Hive metastore and `s3a://warehouse`, so the examples use local files
under `/tmp` inside the container. `spark.jars.ivy` is set because the image's own Ivy setting
points at a folder that does not exist, and `--packages` fails without it.

## Examples

| File | Feature |
|:--|:--|
| `01_geospatial.py` | `geometry` and `geography` types on a v3 table, and the two errors on the way |
| `02_hilbert.py` | Hilbert clustering next to Z-order, with the files-that-can-match count |
| `03_delete_files.py` | Delete files on v2 (Parquet) and v3 (Puffin deletion vector) |
| `04_variant.py` | A Variant column on a v3 table |
| `05_rest_purge.py` | `DROP TABLE PURGE` delegated to a REST catalog (run with `./run-rest.sh`) |
| `06_procedures.py` | `sort_by`, `max-file-group-input-files` and `ignore_missing_files` |
| `07_streaming_merge_append.py` | Merge-append for Structured Streaming writes |
| `08_format_v4.py` | `format-version` 4 is accepted but unsupported |
| `09_pdwr_paths.py` | The two ways out for tables with position deletes |

## The REST example

`./run-rest.sh` starts `apache/iceberg-rest-fixture` in a second container, runs
`05_rest_purge.py` twice against it (`rest-catalog-purge` off, then on) and prints the server's
log lines about the purge.

## Not covered

The Flink `ConvertEqualityDeletes` task, the Kafka Connect failure drills, Flink views and
Iceberg Rust 0.11.0 need Flink, Kafka or Rust and are not run here.
