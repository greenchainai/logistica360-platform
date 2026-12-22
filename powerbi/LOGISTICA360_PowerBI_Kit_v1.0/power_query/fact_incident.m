fxReadCsv("fact_incident.csv", {
 {"incident_id", type text},
 {"shipment_id", type text},
 {"carrier_id", type text},
 {"client_id", type text},
 {"incident_at", type datetime},
 {"incident_type", type text},
 {"severity", type text},
 {"incident_status", type text},
 {"resolved_at", type datetime},
 {"incident_date_key", Int64.Type}
})
