# Kafka Connect sink, Iceberg 1.12.0

`iceberg-sink.json` is a sink configuration. Not run: it needs Kafka and Kafka Connect.

What 1.12.0 changes, taken from the `Coordinator` source in the `apache-iceberg-1.12.0` tag:

- A commit that fails with `CommitFailedException` is retried until
  `iceberg.control.commit.max-consecutive-failures` consecutive failures (default `1`), then the
  coordinator terminates the task. It no longer swallows the failure.
- A failed partial commit is counted in a partial-commit-failures counter and logged as
  `Partial commit ... failed ... will retry`.
- Any other exception (`CommitStateUnknownException`, `ValidationException`, `ForbiddenException` and so on)
  terminates immediately.
