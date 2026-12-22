fxReadCsv("fact_order_line.csv", {
 {"order_id", type text},
 {"line_number", Int64.Type},
 {"client_id", type text},
 {"product_code", type text},
 {"order_date", type date},
 {"requested_delivery_date", type date},
 {"order_status", type text},
 {"currency", type text},
 {"quantity", Int64.Type},
 {"unit_price", Currency.Type},
 {"discount_pct", type number},
 {"line_amount", Currency.Type},
 {"total_weight_kg", type number},
 {"order_date_key", Int64.Type},
 {"requested_delivery_date_key", Int64.Type}
})
