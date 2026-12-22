fxReadCsv("fact_risk_current.csv", {
 {"prediction_id", type text},
 {"shipment_id", type text},
 {"order_id", type text},
 {"client_id", type text},
 {"carrier_id", type text},
 {"dispatch_date_key", Int64.Type},
 {"destination_city", type text},
 {"model_version", type text},
 {"feature_version", type text},
 {"feature_as_of", type datetimezone},
 {"scored_at", type datetimezone},
 {"late_probability", type number},
 {"decision_threshold", type number},
 {"is_high_risk", Int64.Type}
})
