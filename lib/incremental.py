"""Durable change plans and dependency scopes for incremental Gold.

Persist before the Silver commit. Replay reuses this evidence; comparing again
against an already updated Silver would incorrectly hide changes from Gold.
"""

from pathlib import Path
import json, uuid
from logistica360 import KEYS, ENTITIES, checkpoint_fingerprint, classify, digest, key


def plan_root(engine, batch, entity):
    root = Path(
        engine.cfg.get(
            "change_plan_root",
            str(Path(engine.cfg["landing_root"]).parent / "change_plans"),
        )
    )
    return root / batch / checkpoint_fingerprint(engine.cfg) / entity


def local_plan(engine, entity, batch, rows):
    path = plan_root(engine, batch, entity).with_suffix(".json")
    identity = digest(rows)
    if path.exists():
        data = json.loads(path.read_text())
        if data["source_digest"] != identity:
            raise ValueError("Change plan does not match the fixed source")
        return data
    old = {key(r, KEYS[entity]): r for r in engine.store.read("silver." + entity)}
    records = []
    for row in rows:
        previous = old.get(key(row, KEYS[entity]))
        action = classify(previous, row, True)
        record = {c: row[c] for c in KEYS[entity]}
        record["_plan_action"] = action
        if entity == "order_lines":
            record["product_code"] = row["product_code"]
            record["_previous_product_code"] = (
                previous.get("product_code") if previous else None
            )
        records.append(record)
    data = {
        "batch_id": batch,
        "entity": entity,
        "signature": checkpoint_fingerprint(engine.cfg),
        "source_digest": identity,
        "records": records,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    temp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
    temp.replace(path)
    return data


def read_local_plan(engine, entity, batch):
    path = plan_root(engine, batch, entity).with_suffix(".json")
    if not path.exists():
        raise RuntimeError(
            "Missing pre-Silver change plan; rebuild a full Gold reference"
        )
    return json.loads(path.read_text())["records"]


def local_scopes(engine, batch):
    plans = {e: read_local_plan(engine, e, batch) for e in ENTITIES}
    changed = lambda e: [
        {k: r[k] for k in KEYS[e]}
        for r in plans[e]
        if r["_plan_action"] in ["INSERT", "UPDATE"]
    ]
    scopes = {"clients": changed("clients"), "carriers": changed("carriers")}
    orders = changed("orders")
    line_keys = changed("order_lines")
    line_keys += [
        {k: r[k] for k in KEYS["order_lines"]}
        for r in engine.store.scoped_sql(
            "SELECT * FROM silver.order_lines", ["order_id"], orders
        )
    ]
    ship_keys = changed("shipments") + [
        {"shipment_id": r["shipment_id"]}
        for r in engine.store.scoped_sql(
            "SELECT * FROM silver.shipments", ["order_id"], orders
        )
    ]
    scopes["order_lines"] = unique(line_keys, KEYS["order_lines"])
    scopes["shipments"] = unique(ship_keys, ["shipment_id"])
    incidents = changed("incidents") + [
        {"incident_id": r["incident_id"]}
        for r in engine.store.scoped_sql(
            "SELECT * FROM silver.incidents", ["shipment_id"], scopes["shipments"]
        )
    ]
    scopes["incidents"] = unique(incidents, ["incident_id"])
    products = []
    # A version-only advance can change which product description wins across lines.
    for record in plans["order_lines"]:
        if record["_plan_action"] in ["INSERT", "UPDATE", "METADATA"]:
            products += [
                {"product_code": record[c]}
                for c in ["product_code", "_previous_product_code"]
                if record.get(c)
            ]
    scopes["products"] = unique(products, ["product_code"])
    return scopes


def unique(rows, keys):
    return list({tuple(r[k] for k in keys): r for r in rows}.values())


def distributed_plan(engine, entity, batch, source):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    path = engine.spark_path(plan_root(engine, batch, entity))
    spark = engine.spark
    keys = KEYS[entity]
    if DeltaTable.isDeltaTable(spark, path):
        return spark.read.format("delta").load(path)
    columns = list(keys)
    if entity == "order_lines":
        columns += ["product_code"]
    table = "silver." + entity
    if not spark.catalog.tableExists(table):
        plan = source.select(*columns).withColumn("_plan_action", F.lit("INSERT"))
        if entity == "order_lines":
            plan = plan.withColumn("_previous_product_code", F.lit(None).cast("string"))
    else:
        old = spark.table(table).select(
            *keys,
            F.col("_content_hash").alias("_old_hash"),
            F.col("updated_at").alias("_old_version"),
            *(
                [F.col("product_code").alias("_previous_product_code")]
                if entity == "order_lines"
                else []
            )
        )
        joined = source.join(old, keys, "left")
        new = F.col("_old_hash").isNull()
        different = ~F.col("_content_hash").eqNullSafe(F.col("_old_hash"))
        if (
            joined.where(
                ~new & (F.col("updated_at") == F.col("_old_version")) & different
            )
            .limit(1)
            .count()
        ):
            raise RuntimeError("Conflicting versions before change-plan commit")
        action = (
            F.when(new, "INSERT")
            .when(F.col("updated_at") < F.col("_old_version"), "STALE")
            .when((F.col("updated_at") > F.col("_old_version")) & different, "UPDATE")
            .when(F.col("updated_at") > F.col("_old_version"), "METADATA")
            .otherwise("UNCHANGED")
        )
        plan = joined.withColumn("_plan_action", action).select(
            *columns,
            "_plan_action",
            *(["_previous_product_code"] if entity == "order_lines" else [])
        )
    plan = plan.withColumn("_publication_id", F.lit(batch)).withColumn(
        "_execution_signature", F.lit(checkpoint_fingerprint(engine.cfg))
    )
    plan.write.format("delta").mode("errorifexists").save(path)
    return spark.read.format("delta").load(path)


def distributed_scopes(engine, batch):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    spark = engine.spark
    plans = {}
    for e in ENTITIES:
        path = engine.spark_path(plan_root(engine, batch, e))
        if not DeltaTable.isDeltaTable(spark, path):
            raise RuntimeError(
                "Missing pre-Silver change plan; do not infer it after commit"
            )
        plans[e] = spark.read.format("delta").load(path)
    changed = (
        lambda e: plans[e]
        .where(F.col("_plan_action").isin("INSERT", "UPDATE"))
        .select(*KEYS[e])
        .distinct()
    )
    scopes = {"clients": changed("clients"), "carriers": changed("carriers")}
    orders = changed("orders")
    lines = (
        changed("order_lines")
        .unionByName(
            spark.table("silver.order_lines")
            .join(orders, "order_id", "left_semi")
            .select(*KEYS["order_lines"])
        )
        .distinct()
    )
    shipments = (
        changed("shipments")
        .unionByName(
            spark.table("silver.shipments")
            .join(orders, "order_id", "left_semi")
            .select("shipment_id")
        )
        .distinct()
    )
    incidents = (
        changed("incidents")
        .unionByName(
            spark.table("silver.incidents")
            .join(shipments, "shipment_id", "left_semi")
            .select("incident_id")
        )
        .distinct()
    )
    scopes.update(order_lines=lines, shipments=shipments, incidents=incidents)
    product = plans["order_lines"].where(
        F.col("_plan_action").isin("INSERT", "UPDATE", "METADATA")
    )
    scopes["products"] = (
        product.select("product_code")
        .unionByName(
            product.select(F.col("_previous_product_code").alias("product_code"))
        )
        .where("product_code IS NOT NULL")
        .distinct()
    )
    return scopes
