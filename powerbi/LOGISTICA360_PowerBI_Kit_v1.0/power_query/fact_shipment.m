fxReadCsv("fact_shipment.csv", {
 {"shipment_id", type text},
 {"order_id", type text},
 {"client_id", type text},
 {"carrier_id", type text},
 {"dispatch_at", type datetime},
 {"planned_delivery_at", type datetime},
 {"actual_delivery_at", type datetime},
 {"shipment_status", type text},
 {"origin_city", type text},
 {"destination_city", type text},
 {"distance_km", type number},
 {"weight_kg", type number},
 {"shipping_cost", Currency.Type},
 {"is_late", Int64.Type},
 {"dispatch_date_key", Int64.Type},
 {"planned_delivery_date_key", Int64.Type},
 {"actual_delivery_date_key", Int64.Type}
})
