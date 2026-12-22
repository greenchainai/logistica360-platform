fxReadCsv("control_latest.csv", {
 {"layer", type text},
 {"entity", type text},
 {"status", type text},
 {"batch_id", type text},
 {"run_id", type text},
 {"started_at", type datetimezone},
 {"finished_at", type datetimezone},
 {"rows_received", Int64.Type},
 {"rows_rejected", Int64.Type},
 {"rows_inserted", Int64.Type},
 {"rows_updated", Int64.Type},
 {"rows_metadata_updated", Int64.Type},
 {"rows_written", Int64.Type},
 {"rows_target_total", Int64.Type}
})
