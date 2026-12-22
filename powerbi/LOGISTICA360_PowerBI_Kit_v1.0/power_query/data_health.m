fxReadCsv("data_health.csv", {
 {"layer", type text},
 {"entity", type text},
 {"health_status", type text},
 {"evaluated_at", type datetimezone},
 {"rows_received", Int64.Type},
 {"rows_rejected", Int64.Type},
 {"rows_target_total", Int64.Type}
})
