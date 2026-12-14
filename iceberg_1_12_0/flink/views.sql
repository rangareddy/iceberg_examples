-- Feature 9: Iceberg views in Flink SQL (Iceberg 1.12.0, also backported to Flink 2.2, 2.1 and 1.20).
-- Not run: it needs a Flink SQL client. Flink reads views in SQL and creates, drops and renames them
-- through FlinkCatalog.
CREATE CATALOG iceberg_catalog WITH (
  'type' = 'iceberg',
  'catalog-type' = 'hadoop',
  'warehouse' = 'file:///tmp/iceberg_warehouse'
);
USE CATALOG iceberg_catalog;
CREATE DATABASE IF NOT EXISTS flink_views_db;
USE flink_views_db;

CREATE VIEW recent_events AS SELECT id, event_ts FROM events WHERE event_ts > TIMESTAMP '2026-01-01 00:00:00';
SELECT * FROM recent_events;
ALTER VIEW recent_events RENAME TO recent_events_2026;
DROP VIEW recent_events_2026;
