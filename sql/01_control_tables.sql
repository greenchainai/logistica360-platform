-- Spark SQL / Fabric notebook. Fresh v2 Lakehouse; not an in-place migration.
CREATE SCHEMA IF NOT EXISTS control;

CREATE TABLE IF NOT EXISTS control.data_health (
  health_id STRING,
  run_id STRING,
  batch_id STRING,
  layer STRING,
  entity STRING,
  health_status STRING,
  evaluated_at STRING,
  rows_received BIGINT,
  rows_rejected BIGINT,
  rows_target_total BIGINT,
  _content_hash STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS control.load_audit (
  event_id STRING,
  run_id STRING,
  batch_id STRING,
  layer STRING,
  entity STRING,
  source_path STRING,
  status STRING,
  started_at STRING,
  finished_at STRING,
  code_version STRING,
  runtime_code_hash STRING,
  environment STRING,
  config_hash STRING,
  source_revision STRING,
  rows_received BIGINT,
  rows_valid BIGINT,
  rows_written BIGINT,
  rows_inserted BIGINT,
  rows_updated BIGINT,
  rows_deleted BIGINT,
  rows_soft_deleted BIGINT,
  rows_rejected BIGINT,
  rows_deduplicated BIGINT,
  rows_unchanged BIGINT,
  rows_stale BIGINT,
  rows_metadata_updated BIGINT,
  delta_version BIGINT,
  rows_target_total BIGINT,
  error_code STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS control.file_registry (
  registry_id STRING,
  batch_id STRING,
  entity STRING,
  source_path STRING,
  file_sha256 STRING,
  source_revision STRING,
  row_count BIGINT,
  _content_hash STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS control.quality_rejects (
  reject_id STRING,
  batch_id STRING,
  entity STRING,
  row_number BIGINT,
  reason STRING,
  payload_json STRING,
  _content_hash STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS control.watermarks (
  checkpoint_id STRING,
  layer STRING,
  entity STRING,
  batch_id STRING,
  max_updated_at STRING,
  code_version STRING,
  runtime_code_hash STRING,
  environment STRING,
  execution_signature STRING,
  completed_at STRING,
  _content_hash STRING
) USING DELTA;
