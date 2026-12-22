"""Bounded CPU ML bridge; only the declared feature sample reaches the driver."""

from pathlib import Path
import json
from ml_pipeline import FEATURES, FEATURE_VERSION, CUTS, sha_file, prediction_rows
from ml_features import features_for


def require_gold_cut(spark, batch_id, cfg):
    from pyspark.sql import functions as F
    from logistica360 import GOLD_KEYS, checkpoint_fingerprint

    if not batch_id:
        raise ValueError("Pass a confirmed BATCH_ID; do not guess the latest cut")
    from pyspark.sql import Window
    from logistica360 import ENTITIES

    window = Window.partitionBy("layer", "entity").orderBy(
        F.col("completed_at").desc(), F.col("checkpoint_id").desc()
    )
    latest = (
        spark.table("control.watermarks")
        .where(F.col("execution_signature") == checkpoint_fingerprint(cfg))
        .withColumn("_rank", F.row_number().over(window))
        .where("_rank=1")
    )
    required = {("silver", e) for e in ENTITIES} | {("gold", t) for t in GOLD_KEYS}
    found = {
        (r["layer"], r["entity"]): r["batch_id"]
        for r in latest.select("layer", "entity", "batch_id").collect()
    }
    if any(found.get(k) != batch_id for k in required):
        raise ValueError("Cut is incomplete or no longer current")


def prepare_fabric(spark, output, max_rows=50000, batch_id=None, cfg=None):
    from pyspark.sql import functions as F
    from logistica360 import checkpoint_fingerprint

    if cfg is None:
        raise ValueError("Pass the cut configuration")
    require_gold_cut(spark, batch_id, cfg)
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    data = features_for(
        spark, spark.table("silver.shipments").where("dispatch_at IS NOT NULL")
    )
    split = F.when(F.col("actual_delivery_at").isNull(), "pending").otherwise(
        "excluded"
    )
    for name, (start, end, cutoff) in CUTS.items():
        c = (
            (F.col("dispatch_at") < F.lit(end).cast("timestamp"))
            & (
                F.greatest("actual_delivery_at", "updated_at")
                < F.lit(cutoff).cast("timestamp")
            )
            & F.col("actual_delivery_at").isNotNull()
        )
        if start:
            c = c & (F.col("dispatch_at") >= F.lit(start).cast("timestamp"))
        split = F.when(c, name).otherwise(split)
    selected = data.withColumn("split", split).withColumn(
        "late_label",
        F.when(
            F.col("actual_delivery_at").isNotNull(),
            (F.col("actual_delivery_at") > F.col("planned_delivery_at")).cast("int"),
        ),
    )
    selected = selected.select(
        "shipment_id",
        "order_id",
        F.date_format("feature_as_of", "yyyy-MM-dd'T'HH:mm:ssXXX").alias(
            "feature_as_of"
        ),
        F.date_format("updated_at", "yyyy-MM-dd'T'HH:mm:ssXXX").alias(
            "source_updated_at"
        ),
        "split",
        "late_label",
        *FEATURES
    ).persist()
    try:
        count = selected.count()
        if count > max_rows:
            raise ValueError("CPU ML population exceeds the controller limit")
        if selected.groupBy("shipment_id").count().where("count>1").limit(1).count():
            raise ValueError("Duplicate feature key")
        populations = {
            r["split"]: r["count"] for r in selected.groupBy("split").count().collect()
        }
        # Intentional bounded transfer: all ETL before this line stays distributed.
        local = selected.orderBy("shipment_id").toPandas()
        output = Path(output)
        output.parent.mkdir(parents=True, exist_ok=True)
        local.to_csv(output, index=False)
        manifest = {
            "confirmed_batch_id": batch_id,
            "execution_signature": checkpoint_fingerprint(cfg),
            "feature_version": FEATURE_VERSION,
            "features": FEATURES,
            "cuts_utc": CUTS,
            "rows": populations,
            "features_sha256": sha_file(output),
            "hypotheses": [
                "Synthetic stable dispatch attributes; current Silver does not reconstruct real historical availability"
            ],
            "backend": "Spark UTC",
        }
        output.with_suffix(".manifest.json").write_text(
            json.dumps(manifest, indent=2), encoding="utf-8"
        )
        return manifest
    finally:
        selected.unpersist()


def predict_fabric(
    spark, features_csv, model_dir, max_rows=50000, batch_id=None, cfg=None
):
    from types import SimpleNamespace
    from datetime import datetime, timezone
    import hashlib
    from pyspark.sql import functions as F
    from logistica360 import (
        Engine,
        DeltaStore,
        initialize_control,
        checkpoint_fingerprint,
    )
    from fabric_pipeline import merge_delta

    if cfg is None:
        raise ValueError("Pass the cut configuration")
    require_gold_cut(spark, batch_id, cfg)
    prepared = json.loads(Path(features_csv).with_suffix(".manifest.json").read_text())
    if prepared.get("confirmed_batch_id") != batch_id or prepared.get(
        "execution_signature"
    ) != checkpoint_fingerprint(cfg):
        raise ValueError("Features belong to another cut or configuration")
    store = DeltaStore(spark)
    initialize_control(store)
    context = SimpleNamespace(
        store=store,
        cfg=cfg,
        run_id=hashlib.sha256(
            datetime.now(timezone.utc).isoformat().encode()
        ).hexdigest(),
        source=SimpleNamespace(revision=sha_file(features_csv)),
    )

    def work():
        rows = prediction_rows(features_csv, model_dir, max_rows)
        schema = "prediction_id STRING, shipment_id STRING, model_version STRING, feature_as_of STRING, feature_version STRING, late_probability DOUBLE, decision_threshold DOUBLE, is_high_risk BOOLEAN, scored_at STRING, run_id STRING, _content_hash STRING"
        frame = (
            spark.createDataFrame(rows, schema)
            .withColumn("feature_as_of", F.to_timestamp("feature_as_of"))
            .withColumn("scored_at", F.to_timestamp("scored_at"))
        )
        result = merge_delta(
            spark, "gold.shipment_predictions", frame, ["prediction_id"]
        )
        return dict(
            rows_received=len(rows),
            rows_valid=len(rows),
            rows_rejected=0,
            rows_deduplicated=0,
            rows_written=result["rows_inserted"] + result["rows_updated"],
            rows_target_total=store.count("gold.shipment_predictions"),
            **result
        )

    result = Engine.audit(
        context, "ml", "shipment_predictions", batch_id, str(features_csv), work
    )
    result["rows_scored"] = result["rows_received"]
    return result
