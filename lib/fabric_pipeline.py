"""Distributed PySpark/Delta execution; HTTP reception remains bounded on the driver.

No entity is collected to Python. Only metrics and bounded control rows are returned.
Requires one writer per target and a new v2 DEV Lakehouse (see MIGRATION.md).
"""

from datetime import datetime
from pathlib import Path
import csv
import hashlib
import io
import json
import uuid

from logistica360 import (
    ENTITIES,
    EXPECTED,
    KEYS,
    PARENTS,
    INTS,
    NUMS,
    TIMES,
    DATES,
    BOOLS,
    GOLD_KEYS,
    Engine,
    DeltaStore,
    LocalSource,
    GitHubSource,
    initialize_control,
    zero_metrics,
    now,
)


def _spark():
    from pyspark.sql import functions as F, types as T, Window

    return F, T, Window


def hash_content(df, columns):
    F, _, _ = _spark()
    columns = [c for c in columns if c != "updated_at" and not c.startswith("_")]
    if not columns:
        raise ValueError("Empty content contract")
    return df.withColumn(
        "_content_hash",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c) for c in columns]), {"ignoreNullFields": "false"}
            ),
            256,
        ),
    )


def merge_delta(spark, table, source, keys, freshness=False):
    """Classify before MERGE; metadata advances are a subset of unchanged.

    Classification/history attribution assumes exclusive writers. Delta has no
    transaction spanning target, audit and checkpoint. A post-commit failure
    needs the runbook; replay counts must not replace the first attempt's effects.
    """
    from delta.tables import DeltaTable

    F, _, _ = _spark()
    if (
        source.where(F.expr(" OR ".join(f"`{k}` IS NULL" for k in keys)))
        .limit(1)
        .count()
    ):
        raise ValueError("Null MERGE key")
    if source.groupBy(*keys).count().where("count > 1").limit(1).count():
        raise ValueError("Duplicate MERGE source key")
    if source.where(F.col("_content_hash").isNull()).limit(1).count():
        raise ValueError("Null content hash")
    result = zero_metrics()
    exists = spark.catalog.tableExists(table)
    if exists and not source.limit(1).count():
        return result
    if not exists:
        count = source.count()
        source.write.format("delta").mode("errorifexists").saveAsTable(table)
        result.update(
            rows_inserted=count,
            delta_version=int(
                DeltaTable.forName(spark, table).history(1).first()["version"]
            ),
        )
        return result
    target_df = spark.table(table)
    if target_df.groupBy(*keys).count().where("count > 1").limit(1).count():
        raise ValueError("Duplicate MERGE target key")
    target = target_df.select(
        *keys,
        F.col("_content_hash").alias("_old_hash"),
        *([F.col("updated_at").alias("_old_version")] if freshness else []),
    )
    joined = source.join(target, keys, "left")
    new = F.col("_old_hash").isNull()
    different = ~F.col("_content_hash").eqNullSafe(F.col("_old_hash"))
    if freshness:
        if (
            joined.where(
                ~new & (F.col("updated_at") == F.col("_old_version")) & different
            )
            .limit(1)
            .count()
        ):
            raise RuntimeError("Conflicting equal-timestamp versions")
        action = (
            F.when(new, "INSERT")
            .when(F.col("updated_at") < F.col("_old_version"), "STALE")
            .when((F.col("updated_at") > F.col("_old_version")) & different, "UPDATE")
            .when(F.col("updated_at") > F.col("_old_version"), "METADATA")
            .otherwise("UNCHANGED")
        )
    else:
        action = F.when(new, "INSERT").when(different, "UPDATE").otherwise("UNCHANGED")
    classified = joined.withColumn("_action", action).persist()
    try:
        counts = {
            r["_action"]: r["count"]
            for r in classified.groupBy("_action").count().collect()
        }
        result.update(
            rows_inserted=counts.get("INSERT", 0),
            rows_updated=counts.get("UPDATE", 0),
            rows_unchanged=counts.get("UNCHANGED", 0) + counts.get("METADATA", 0),
            rows_metadata_updated=counts.get("METADATA", 0),
            rows_stale=counts.get("STALE", 0),
        )
        if (
            result["rows_inserted"]
            + result["rows_updated"]
            + result["rows_metadata_updated"]
            == 0
        ):
            # Classifications are confirmed; no physical write means no new commit to attribute.
            return result
        if "is_active" in source.columns:
            old = target_df.select(*keys, F.col("is_active").alias("_was_active"))
            result["rows_soft_deleted"] = (
                classified.join(old, keys)
                .where(
                    (F.col("_action") == "UPDATE")
                    & F.col("_was_active")
                    & ~F.col("is_active")
                )
                .count()
            )
        writer = DeltaTable.forName(spark, table)
        before = int(writer.history(1).first()["version"])
        rows = classified.select(*source.columns, "_action")
        predicate = " AND ".join(f"t.`{c}` = s.`{c}`" for c in keys)
        update = {c: f"s.`{c}`" for c in source.columns}
        insert = dict(update)
        merge = (
            writer.alias("t")
            .merge(rows.alias("s"), predicate)
            .whenMatchedUpdate(condition="s._action = 'UPDATE'", set=update)
        )
        if freshness:
            merge = merge.whenMatchedUpdate(
                condition="s._action = 'METADATA'",
                set={
                    c: f"s.`{c}`"
                    for c in source.columns
                    if c == "updated_at" or c.startswith("_")
                },
            )
        merge.whenNotMatchedInsert(values=insert).execute()
        commit = writer.history(1).first().asDict()
        if commit["version"] <= before or commit["operation"] != "MERGE":
            raise RuntimeError("Unattributed Delta commit: reconcile before retry")
        metrics = commit.get("operationMetrics") or {}
        expected = {
            "numTargetRowsInserted": result["rows_inserted"],
            "numTargetRowsUpdated": result["rows_updated"]
            + result["rows_metadata_updated"],
        }
        for name, value in expected.items():
            if name not in metrics or int(metrics[name]) != value:
                raise RuntimeError(
                    "Delta metrics unavailable or mismatch: reconcile commit"
                )
        result["delta_version"] = int(commit["version"])
        return result
    finally:
        classified.unpersist()


class FabricEngine:
    """Same entry points as Engine; distributed entity transformations."""

    manifest = Engine.manifest
    audit = Engine.audit
    checkpoint = Engine.checkpoint
    checkpoint_exists = Engine.checkpoint_exists
    run = Engine.run

    def __init__(self, cfg, spark):
        if not cfg.get("single_writer_ack", False):
            raise ValueError(
                "Configure one writer and set single_writer_ack; see OPERATIONS.md"
            )
        self.cfg, self.spark = dict(cfg), spark
        self.run_id = str(uuid.uuid4())
        self.limit = cfg.get("max_driver_rows", 50000)  # control rows only
        self._manifest_cache = {}
        self.source = (
            LocalSource(cfg["local_source_root"])
            if cfg["source_mode"] == "local"
            else GitHubSource(cfg)
        )
        self.store = DeltaStore(spark, self.limit)
        initialize_control(self.store)

    def _metrics(self, frame, metrics, rejected=0, deduplicated=0, received=None):
        return dict(
            rows_received=frame.count() if received is None else received,
            rows_valid=(frame.count() if received is None else received) - rejected,
            rows_rejected=rejected,
            rows_deduplicated=deduplicated,
            rows_written=metrics["rows_inserted"]
            + metrics["rows_updated"]
            + metrics["rows_metadata_updated"],
            **metrics,
        )

    @staticmethod
    def spark_path(path):
        text = str(path)
        prefix = "/lakehouse/default/Files/"
        return "Files/" + text[len(prefix) :] if text.startswith(prefix) else text

    def bronze(self, entity, path):
        F, T, _ = _spark()
        manifest, batch = self.manifest(path)
        entry = next(f for f in manifest["files"] if f["file"] == entity + ".csv")

        def work():
            if self.checkpoint_exists("bronze", entity, batch):
                return {"status": "SKIPPED"}
            payload = self.source.read(path + "/" + entry["file"])
            if hashlib.sha256(payload).hexdigest() != entry["sha256"]:
                raise ValueError("SHA256 mismatch")
            if (
                next(csv.reader(io.StringIO(payload.decode("utf-8-sig"))), None)
                != EXPECTED[entity]
            ):
                raise ValueError("CSV header mismatch")
            folder = Path(self.cfg["landing_root"]) / batch
            folder.mkdir(parents=True, exist_ok=True)
            for dest, data in [
                (folder / entry["file"], payload),
                (folder / "manifest.json", self._manifest_cache[path][2]),
            ]:
                if dest.exists() and dest.read_bytes() != data:
                    raise ValueError("Immutable Landing collision")
                dest.write_bytes(data)
            schema = T.StructType(
                [T.StructField(c, T.StringType(), True) for c in EXPECTED[entity]]
            )
            raw = (
                self.spark.read.schema(schema)
                .option("header", True)
                .option("multiLine", True)
                .option("mode", "FAILFAST")
                .option("quote", '"')
                .option("escape", '"')
                .csv(self.spark_path(folder / entry["file"]))
            )
            raw = raw.persist()
            try:
                count = raw.count()
                if count != entry["rows"]:
                    raise ValueError("CSV record count differs from manifest")
                bronze = raw.select(
                    F.to_json(
                        F.struct(*raw.columns), {"ignoreNullFields": "false"}
                    ).alias("payload_json")
                )
                bronze = (
                    bronze.withColumn("batch_id", F.lit(batch))
                    .withColumn("source_path", F.lit(path + "/" + entry["file"]))
                    .withColumn("file_sha256", F.lit(entry["sha256"]))
                    .withColumn("source_revision", F.lit(self.source.revision))
                    .withColumn("ingested_at", F.lit(now()))
                    .withColumn("_raw_hash", F.sha2("payload_json", 256))
                )
                table = "bronze." + entity
                exists = self.store.exists(table)
                prior = (
                    self.spark.table(table).where(F.col("batch_id") == batch).count()
                    if exists
                    else 0
                )
                writer = bronze.write.format("delta").mode("overwrite")
                if exists:
                    writer = writer.option("replaceWhere", f"batch_id = '{batch}'")
                else:
                    writer = writer.partitionBy("batch_id")
                writer.saveAsTable(table)
                reg = dict(
                    registry_id=hashlib.sha256((batch + entity).encode()).hexdigest(),
                    batch_id=batch,
                    entity=entity,
                    source_path=path + "/" + entry["file"],
                    file_sha256=entry["sha256"],
                    source_revision=self.source.revision,
                    row_count=count,
                )
                from logistica360 import digest

                reg["_content_hash"] = digest(reg)
                self.store.merge("control.file_registry", [reg], ["registry_id"])
                metrics = zero_metrics()
                # Bronze replaces a partition: its effects are transport, not business modifications.
                metrics.update(
                    rows_inserted=count if not prior else 0,
                    rows_updated=count if prior else 0,
                )
                return dict(
                    rows_received=count,
                    rows_valid=count,
                    rows_rejected=0,
                    rows_deduplicated=0,
                    rows_written=count,
                    rows_target_total=self.store.count(table),
                    **metrics,
                )
            finally:
                raw.unpersist()

        result = self.audit("bronze", entity, batch, path, work)
        if result.get("status") != "SKIPPED":
            self.checkpoint("bronze", entity, batch)
        return batch

    def typed(self, entity, raw):
        F, T, _ = _spark()
        columns = EXPECTED[entity]
        schema = T.StructType([T.StructField(c, T.StringType()) for c in columns])
        df = raw.select(
            F.from_json("payload_json", schema).alias("r"),
            "source_path",
            "batch_id",
            "payload_json",
        ).select("r.*", "source_path", "batch_id", "payload_json")
        errors = []
        for col in columns:
            original = F.when(F.trim(F.col(col)) != "", F.trim(F.col(col)))
            df = df.withColumn(col, original)
            if col in INTS | NUMS | TIMES | DATES | BOOLS:
                raw_name = "_raw_" + col
                df = df.withColumn(raw_name, F.col(col))
                if col in BOOLS:
                    value = F.when(F.lower(F.col(col)).isin("true", "1"), True).when(
                        F.lower(F.col(col)).isin("false", "0"), False
                    )
                else:
                    kind = (
                        "INT"
                        if col in INTS
                        else (
                            "DECIMAL(18,3)"
                            if col in NUMS
                            else "DATE" if col in DATES else "TIMESTAMP"
                        )
                    )
                    value = F.expr(f"try_cast(`{col}` AS {kind})")
                    if col in TIMES:
                        value = F.to_utc_timestamp(value, "Europe/Madrid")
                df = df.withColumn(col, value)
                errors.append(
                    F.when(
                        F.col(raw_name).isNotNull() & F.col(col).isNull(),
                        F.lit("INVALID_TYPE:" + col),
                    )
                )
            elif col.endswith("city") or col.endswith("province"):
                df = df.withColumn(col, F.initcap(F.col(col)))
            elif col in {
                "country",
                "destination_country",
                "currency",
                "order_status",
                "shipment_status",
                "incident_status",
                "severity",
                "service_level",
                "transport_type",
                "sales_channel",
                "incident_type",
                "client_segment",
            }:
                df = df.withColumn(col, F.upper(F.col(col)))
        for col in KEYS[entity] + ["created_at", "updated_at"]:
            errors.append(F.when(F.col(col).isNull(), F.lit("REQUIRED:" + col)))
        errors.append(
            F.when(
                F.col("updated_at") < F.col("created_at"),
                F.lit("UPDATED_BEFORE_CREATED"),
            )
        )
        for col in {
            "quantity",
            "unit_price",
            "unit_weight_kg",
            "distance_km",
            "weight_kg",
            "shipping_cost",
        } & set(columns):
            invalid = F.col(col).isNull() | (F.col(col) < 0)
            if col == "quantity":
                invalid = invalid | (F.col(col) == 0)
            errors.append(F.when(invalid, F.lit("INVALID_RANGE:" + col)))

        def rule(code, failure):
            errors.append(F.when(failure, F.lit(code)))

        if entity == "order_lines":
            rule(
                "INVALID_LINE",
                F.col("line_number").isNull()
                | (F.col("line_number") < 1)
                | F.col("product_code").isNull(),
            )
            rule(
                "INVALID_RANGE:discount_pct",
                F.col("discount_pct").isNull() | ~F.col("discount_pct").between(0, 100),
            )
        if entity == "shipments":
            rule("MISSING_PLANNED_DELIVERY", F.col("planned_delivery_at").isNull())
            rule(
                "DELIVERY_BEFORE_DISPATCH",
                F.col("actual_delivery_at").isNotNull()
                & (
                    F.col("dispatch_at").isNull()
                    | (F.col("actual_delivery_at") < F.col("dispatch_at"))
                ),
            )
            rule(
                "DELIVERED_WITHOUT_DATE",
                (F.col("shipment_status") == "DELIVERED")
                & F.col("actual_delivery_at").isNull(),
            )
        if entity == "incidents":
            rule(
                "RESOLVED_BEFORE_INCIDENT", F.col("resolved_at") < F.col("incident_at")
            )
        return df.withColumn(
            "_errors", F.filter(F.array(*errors), lambda x: x.isNotNull())
        )

    def silver(self, entity, path):
        F, _, Window = _spark()
        _, batch = self.manifest(path)

        def work():
            if self.checkpoint_exists("silver", entity, batch):
                return {"status": "SKIPPED"}
            if not all(self.checkpoint_exists("bronze", e, batch) for e in ENTITIES):
                raise RuntimeError("Complete Bronze publication required")
            raw = self.spark.table("bronze." + entity).where(F.col("batch_id") == batch)
            evaluated = self.typed(entity, raw)
            for fk, parent, pk in PARENTS.get(entity, []):
                parent_keys = (
                    self.spark.table("silver." + parent)
                    .select(F.col(pk).alias("_parent_key"))
                    .distinct()
                )
                evaluated = evaluated.join(
                    parent_keys, evaluated[fk] == parent_keys["_parent_key"], "left"
                )
                evaluated = evaluated.withColumn(
                    "_errors",
                    F.when(
                        F.col("_parent_key").isNull(),
                        F.array_union("_errors", F.array(F.lit("FK_NOT_FOUND:" + fk))),
                    ).otherwise(F.col("_errors")),
                ).drop("_parent_key")
            evaluated = evaluated.persist()
            try:
                received = evaluated.count()
                invalid = evaluated.where(F.size("_errors") > 0)
                rejected = invalid.count()
                rejects = invalid.select(
                    F.sha2(
                        F.concat_ws("|", F.lit(batch), F.lit(entity), "payload_json"),
                        256,
                    ).alias("reject_id"),
                    F.lit(batch).alias("batch_id"),
                    F.lit(entity).alias("entity"),
                    F.lit(None).cast("long").alias("row_number"),
                    F.concat_ws("|", "_errors").alias("reason"),
                    "payload_json",
                ).distinct()
                rejects = hash_content(rejects, rejects.columns)
                merge_delta(
                    self.spark, "control.quality_rejects", rejects, ["reject_id"]
                )
                valid = evaluated.where(F.size("_errors") == 0).select(
                    *EXPECTED[entity],
                    F.col("batch_id").alias("_batch_id"),
                    F.col("source_path").alias("_source_path"),
                )
                valid = hash_content(valid, EXPECTED[entity])
                exact = valid.dropDuplicates(
                    KEYS[entity] + ["updated_at", "_content_hash"]
                )
                if (
                    exact.groupBy(*KEYS[entity], "updated_at")
                    .agg(F.countDistinct("_content_hash").alias("versions"))
                    .where("versions > 1")
                    .limit(1)
                    .count()
                ):
                    raise RuntimeError("Conflicting versions in publication")
                window = Window.partitionBy(*KEYS[entity]).orderBy(
                    F.col("updated_at").desc(), F.col("_content_hash").desc()
                )
                selected = (
                    exact.withColumn("_rank", F.row_number().over(window))
                    .where("_rank = 1")
                    .drop("_rank")
                    .persist()
                )
                try:
                    selected_count = selected.count()
                    from incremental import distributed_plan

                    distributed_plan(self, entity, batch, selected)
                    metrics = merge_delta(
                        self.spark, "silver." + entity, selected, KEYS[entity], True
                    )
                    return dict(
                        rows_received=received,
                        rows_valid=received - rejected,
                        rows_rejected=rejected,
                        rows_deduplicated=received - rejected - selected_count,
                        rows_written=metrics["rows_inserted"]
                        + metrics["rows_updated"]
                        + metrics["rows_metadata_updated"],
                        rows_target_total=self.store.count("silver." + entity),
                        **metrics,
                    )
                finally:
                    selected.unpersist()
            finally:
                evaluated.unpersist()

        result = self.audit("silver", entity, batch, path, work)
        if result.get("status") != "SKIPPED":
            self.checkpoint("silver", entity, batch)
        return batch

    def build_gold(self, table, scopes=None):
        F, _, Window = _spark()

        def read(entity):
            data = self.spark.table("silver." + entity)
            if scopes is not None and entity in ["clients", "carriers"]:
                data = data.join(scopes[entity], KEYS[entity], "left_semi")
            return data

        if table == "dim_client":
            return read("clients").select(
                "client_id",
                "client_name",
                "client_segment",
                "city",
                "province",
                "country",
                "is_active",
            )
        if table == "dim_carrier":
            return read("carriers").select(
                "carrier_id",
                "carrier_name",
                "service_level",
                "transport_type",
                "is_active",
            )
        if table == "dim_product":
            data = read("order_lines")
            if scopes is not None:
                data = data.join(scopes["products"], "product_code", "left_semi")
            if (
                data.groupBy("product_code", "updated_at")
                .agg(
                    F.countDistinct(
                        F.struct("product_description", "product_category")
                    ).alias("n")
                )
                .where("n > 1")
                .limit(1)
                .count()
            ):
                raise ValueError("Conflicting product attributes")
            w = Window.partitionBy("product_code").orderBy(
                F.col("updated_at").desc(), "order_id", "line_number"
            )
            return (
                data.withColumn("_rank", F.row_number().over(w))
                .where("_rank = 1")
                .select("product_code", "product_description", "product_category")
            )
        if table == "dim_date":
            start, end = self.cfg["calendar_start"], self.cfg["calendar_end"]
            datetime.strptime(start, "%Y-%m-%d")
            datetime.strptime(end, "%Y-%m-%d")
            return (
                self.spark.range(1)
                .select(
                    F.explode(
                        F.sequence(F.lit(start).cast("date"), F.lit(end).cast("date"))
                    ).alias("date")
                )
                .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("long"))
                .withColumn("year", F.year("date"))
                .withColumn("month", F.month("date"))
                .withColumn("day", F.dayofmonth("date"))
                .withColumn("weekday", F.pmod(F.dayofweek("date") + 5, F.lit(7)) + 1)
            )
        orders = read("orders").select(
            "order_id",
            "client_id",
            "order_date",
            "requested_delivery_date",
            "order_status",
            "currency",
        )
        if table == "fact_order_line":
            frame = (
                (
                    read("order_lines").join(
                        scopes["order_lines"], KEYS["order_lines"], "left_semi"
                    )
                    if scopes is not None
                    else read("order_lines")
                )
                .join(orders, "order_id")
                .select(
                    "order_id",
                    "line_number",
                    "client_id",
                    "product_code",
                    "order_date",
                    "requested_delivery_date",
                    "order_status",
                    "currency",
                    "quantity",
                    "unit_price",
                    "discount_pct",
                    "unit_weight_kg",
                )
            )
            return frame.withColumn(
                "line_amount",
                F.round(
                    F.col("quantity")
                    * F.col("unit_price")
                    * (1 - F.col("discount_pct") / 100),
                    2,
                ).cast("decimal(18,2)"),
            ).withColumn(
                "total_weight_kg",
                F.round(F.col("quantity") * F.col("unit_weight_kg"), 2),
            )
        shipments = read("shipments").join(
            orders.select("order_id", "client_id"), "order_id"
        )
        if table == "fact_shipment":
            if scopes is not None:
                shipments = shipments.join(
                    scopes["shipments"], "shipment_id", "left_semi"
                )
            return shipments.select(
                "shipment_id",
                "order_id",
                "client_id",
                "carrier_id",
                "dispatch_at",
                "planned_delivery_at",
                "actual_delivery_at",
                "shipment_status",
                "origin_city",
                "destination_city",
                "distance_km",
                "weight_kg",
                "shipping_cost",
            ).withColumn(
                "is_late",
                F.when(
                    F.col("actual_delivery_at").isNotNull(),
                    (F.col("actual_delivery_at") > F.col("planned_delivery_at")).cast(
                        "int"
                    ),
                ),
            )
        if table == "fact_incident":
            return (
                (
                    read("incidents").join(
                        scopes["incidents"], "incident_id", "left_semi"
                    )
                    if scopes is not None
                    else read("incidents")
                )
                .join(
                    shipments.select("shipment_id", "carrier_id", "client_id"),
                    "shipment_id",
                )
                .select(
                    "incident_id",
                    "shipment_id",
                    "carrier_id",
                    "client_id",
                    "incident_at",
                    "incident_type",
                    "severity",
                    "incident_status",
                    "resolved_at",
                )
            )
        raise ValueError("Unknown Gold table")

    def gold(self, table, path):
        F, _, _ = _spark()
        _, batch = self.manifest(path)

        def work():
            if self.checkpoint_exists("gold", table, batch):
                return {"status": "SKIPPED"}
            if not all(self.checkpoint_exists("silver", e, batch) for e in ENTITIES):
                raise RuntimeError("Silver layer incomplete")
            manifest, _ = self.manifest(path)
            scopes = None
            if (
                self.cfg.get("gold_mode", "incremental") == "incremental"
                and manifest["mode"] != "initial_snapshot"
            ):
                from incremental import distributed_scopes

                if not hasattr(self, "_scope_cache"):
                    self._scope_cache = {}
                if batch not in self._scope_cache:
                    self._scope_cache[batch] = distributed_scopes(self, batch)
                scopes = self._scope_cache[batch]
            frame = self.build_gold(table, scopes)
            for col in [
                "order_date",
                "requested_delivery_date",
                "dispatch_at",
                "planned_delivery_at",
                "actual_delivery_at",
                "incident_at",
            ]:
                if col in frame.columns:
                    date = (
                        F.from_utc_timestamp(F.col(col), "Europe/Madrid")
                        if col in TIMES
                        else F.col(col)
                    )
                    name = col.replace("_at", "").replace("_date", "") + "_date_key"
                    frame = frame.withColumn(
                        name, F.date_format(date, "yyyyMMdd").cast("long")
                    )
                    day = F.to_date(date)
                    if (
                        frame.where(
                            day.isNotNull()
                            & ~day.between(
                                self.cfg["calendar_start"], self.cfg["calendar_end"]
                            )
                        )
                        .limit(1)
                        .count()
                    ):
                        raise ValueError("Fact date outside configured calendar")
            frame = hash_content(frame, frame.columns).persist()
            try:
                count = frame.count()
                metrics = merge_delta(
                    self.spark, "gold." + table, frame, GOLD_KEYS[table]
                )
                return dict(
                    rows_received=count,
                    rows_valid=count,
                    rows_rejected=0,
                    rows_deduplicated=0,
                    rows_written=metrics["rows_inserted"] + metrics["rows_updated"],
                    rows_target_total=self.store.count("gold." + table),
                    **metrics,
                )
            finally:
                frame.unpersist()

        result = self.audit("gold", table, batch, path, work)
        if result.get("status") != "SKIPPED":
            self.checkpoint("gold", table, batch)
