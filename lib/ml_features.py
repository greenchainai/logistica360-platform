"""Distributed preparation shared with the CPU experiment's feature contract."""

from ml_pipeline import FEATURES, FEATURE_VERSION, CUTS


def features_for(spark, shipments):
    from pyspark.sql import functions as F
    import math

    orders = spark.table("silver.orders").select("order_id", "order_date")
    carriers = spark.table("silver.carriers").select("carrier_id", "service_level")
    data = shipments.join(orders, "order_id").join(carriers, "carrier_id")
    weekday = F.pmod(F.dayofweek("order_date") + 5, F.lit(7))
    return (
        data.withColumn("feature_as_of", F.col("dispatch_at"))
        .withColumn("log_distance", F.log1p("distance_km"))
        .withColumn("log_weight", F.log1p("weight_kg"))
        .withColumn("log_cost", F.log1p("shipping_cost"))
        .withColumn(
            "planned_hours",
            (
                F.col("planned_delivery_at").cast("long")
                - F.col("dispatch_at").cast("long")
            )
            / 3600.0,
        )
        .withColumn("weekday_sin", F.sin(weekday * F.lit(2 * math.pi / 7)))
        .withColumn("weekday_cos", F.cos(weekday * F.lit(2 * math.pi / 7)))
        .withColumn("is_express", (F.col("service_level") == "EXPRESS").cast("double"))
    )


def prepared_training(spark):
    from pyspark.sql import functions as F

    data = features_for(
        spark,
        spark.table("silver.shipments").where(
            "dispatch_at IS NOT NULL AND actual_delivery_at IS NOT NULL"
        ),
    )
    label = (F.col("actual_delivery_at") > F.col("planned_delivery_at")).cast("int")
    split = F.lit("excluded")
    for name, (start, end, cutoff) in CUTS.items():
        condition = (F.col("dispatch_at") < F.lit(end).cast("timestamp")) & (
            F.greatest("actual_delivery_at", "updated_at")
            < F.lit(cutoff).cast("timestamp")
        )
        if start:
            condition = condition & (
                F.col("dispatch_at") >= F.lit(start).cast("timestamp")
            )
        split = F.when(condition, name).otherwise(split)
    return (
        data.withColumn("late_label", label)
        .withColumn("split", split)
        .select(
            "shipment_id", "order_id", "feature_as_of", "split", "late_label", *FEATURES
        )
    )
