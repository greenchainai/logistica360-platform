-- Spark SQL; attempts and effects are separate. Do not SUM all SUCCESS retries.
SELECT run_id,batch_id,layer,entity,status,source_revision,code_version,
       rows_received,rows_rejected,rows_deduplicated,
       rows_inserted,rows_updated,rows_metadata_updated,rows_unchanged,rows_stale,
       rows_written,rows_target_total,delta_version,error_code
FROM control.load_audit
WHERE status <> 'RUNNING'
ORDER BY started_at,layer,entity;

-- Historical completion by batch/signature; this does not prove that cut is still current.
SELECT environment,execution_signature,batch_id,
       COUNT(DISTINCT entity) AS completed_gold_tables
FROM control.watermarks
WHERE layer='gold' AND entity IN
 ('dim_client','dim_carrier','dim_product','dim_date',
  'fact_order_line','fact_shipment','fact_incident')
GROUP BY environment,execution_signature,batch_id;

-- Candidate reduction is a count of rows evaluated, not a byte-scan or speed metric.
SELECT run_id,batch_id,entity,rows_received AS candidate_rows,
       rows_target_total,rows_inserted,rows_updated,rows_written
FROM control.load_audit WHERE layer='gold' AND status='SUCCESS';

SELECT entity,reason,COUNT(*) AS distinct_rejected_payloads
FROM control.quality_rejects GROUP BY entity,reason;

-- Reconciliation of each successful attempt, not a sum across attempts.
SELECT * FROM control.load_audit
WHERE status='SUCCESS' AND
 (rows_received <> rows_rejected+rows_deduplicated+rows_inserted+rows_updated+rows_unchanged+rows_stale
 OR rows_written <> rows_inserted+rows_updated+rows_metadata_updated);
