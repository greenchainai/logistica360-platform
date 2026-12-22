"""Versioned CSV, paginated JSON and incident JSONL transport contracts.

Local decoding is bounded. Spark decoding uses explicit schemas and distributed
expressions; no entity DataFrame is collected to Python.
"""

import csv
import hashlib
import io
import json
import re
from pathlib import Path
from logistica360 import ENTITIES, EXPECTED, INTS, digest

SHIP_PATHS = {c: c for c in EXPECTED["shipments"]}
SHIP_PATHS.update(
    {
        "origin_city": "route.origin.city",
        "origin_province": "route.origin.province",
        "destination_city": "route.destination.city",
        "destination_province": "route.destination.province",
        "distance_km": "route.distance_km",
        "weight_kg": "cargo.weight_kg",
        "shipping_cost": "charges.shipping_cost",
        "dispatch_at": "schedule.dispatch_at",
        "planned_delivery_at": "schedule.planned_delivery_at",
        "actual_delivery_at": "schedule.actual_delivery_at",
    }
)
INCIDENT_PATHS = {c: "payload." + c for c in EXPECTED["incidents"]}
INCIDENT_PATHS["description"] = "payload.details.description"
PATHS = {"shipments": SHIP_PATHS, "incidents": INCIDENT_PATHS}
FORMATS = {
    "clients": "csv_v1",
    "carriers": "csv_v1",
    "orders": "csv_v1",
    "order_lines": "csv_v1",
    "shipments": "json_api_v1",
    "incidents": "jsonl_v1",
}


def value_at(record, path):
    for key in path.split("."):
        if record is None:
            return None
        if not isinstance(record, dict):
            raise ValueError("JSON object required at " + key)
        record = record.get(key)
    if isinstance(record, (dict, list, bool)):
        raise ValueError("Scalar business field required")
    return None if record is None else str(record)


def object_from_row(entity, row):
    result = {}
    for column, path in PATHS[entity].items():
        target = result
        keys = path.split(".")
        for k in keys[:-1]:
            target = target.setdefault(k, {})
        value = row.get(column) or None
        if value is not None and column in INTS:
            value = int(value)
        target[keys[-1]] = value
    if entity == "incidents":
        result.update(schema_version="incident.event.v1", event_type="incident.upsert")
    return result


def validate_manifest(manifest):
    if (
        manifest.get("schema_version") != "multiformat.v1"
        or manifest.get("mode") not in ["initial_snapshot", "delta_upsert"]
        or manifest.get("timezone") != "Europe/Madrid"
    ):
        raise ValueError("Unsupported multiformat manifest")
    entries = manifest.get("files", [])
    if len(entries) != 6 or sorted(e.get("entity", "") for e in entries) != sorted(
        ENTITIES
    ):
        raise ValueError("Six unique entity entries required")
    seen = set()
    for entry in entries:
        if entry.get("format") != FORMATS[entry["entity"]]:
            raise ValueError("Format/entity contract mismatch")
        parts = entry.get("parts", [])
        if not parts or len(parts) > 1024 or entry.get("file") != parts[0].get("file"):
            raise ValueError("Invalid source parts")
        if type(entry.get("rows")) is not int or entry["rows"] != sum(
            p.get("rows", -1) for p in parts
        ):
            raise ValueError("Invalid entity count")
        if entry["format"] != "json_api_v1" and len(parts) != 1:
            raise ValueError("Only API JSON supports pages")
        for part in parts:
            name = part.get("file", "")
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) or name in seen:
                raise ValueError("Unsafe or repeated source filename")
            seen.add(name)
            if (
                type(part.get("rows")) is not int
                or part["rows"] < 0
                or not re.fullmatch(r"[a-f0-9]{64}", part.get("sha256", ""))
            ):
                raise ValueError("Invalid source part metadata")


def entry_for(manifest, entity):
    return next(e for e in manifest["files"] if e["entity"] == entity)


def land(engine, path, batch, entry):
    folder = Path(engine.cfg["landing_root"]) / batch
    folder.mkdir(parents=True, exist_ok=True)
    parts = []
    for part in entry["parts"]:
        source_path = path + "/" + part["file"]
        raw = engine.source.read(source_path)
        if hashlib.sha256(raw).hexdigest() != part["sha256"]:
            raise ValueError("SHA256 mismatch")
        if entry["format"] == "csv_v1":
            header = next(csv.reader(io.StringIO(raw.decode("utf-8-sig"))), None)
            if header != EXPECTED[entry["entity"]]:
                raise ValueError("CSV header mismatch")
        destination = folder / part["file"]
        if destination.exists() and destination.read_bytes() != raw:
            raise ValueError("Immutable Landing collision")
        destination.write_bytes(raw)
        parts.append(
            {
                **part,
                "source_path": source_path,
                "landing_path": str(destination),
                "raw": raw,
            }
        )
    name = engine.cfg.get("manifest_name", "manifest.multiformat.json")
    destination = folder / name
    raw = engine._manifest_cache[path][2]
    if destination.exists() and destination.read_bytes() != raw:
        raise ValueError("Immutable Landing collision")
    destination.write_bytes(raw)
    return parts


def strict_json(raw):
    def reject_constant(value):
        raise ValueError("Non-JSON numeric constant: " + value)

    def unique_keys(pairs):
        result = {}
        for k, v in pairs:
            if k in result:
                raise ValueError("Duplicate JSON object key")
            result[k] = v
        return result

    return json.loads(
        raw, parse_constant=reject_constant, object_pairs_hook=unique_keys
    )


def local_records(entity, entry, parts, limit=50000):
    records = []
    for index, part in enumerate(parts):
        raw = part["raw"].decode("utf-8-sig")
        if entry["format"] == "csv_v1":
            reader = csv.DictReader(io.StringIO(raw))
            if reader.fieldnames != EXPECTED[entity]:
                raise ValueError("CSV header mismatch")
            data = list(reader)
            if any(None in r or any(v is None for v in r.values()) for r in data):
                raise ValueError("Malformed CSV row")
        elif entry["format"] == "json_api_v1":
            page = strict_json(raw)
            expected = {
                "page": index + 1,
                "total_pages": len(parts),
                "total_records": entry["rows"],
                "next_file": (
                    parts[index + 1]["file"] if index + 1 < len(parts) else None
                ),
            }
            if (
                not isinstance(page, dict)
                or page.get("schema_version") != "shipment.api.v1"
                or page.get("entity") != entity
                or page.get("pagination") != expected
                or not isinstance(page.get("data"), list)
            ):
                raise ValueError("API page envelope mismatch")
            data = page["data"]
        else:
            data = [strict_json(line) for line in raw.splitlines() if line.strip()]
            if any(
                not isinstance(r, dict)
                or r.get("schema_version") != "incident.event.v1"
                or r.get("event_type") != "incident.upsert"
                or not isinstance(r.get("payload"), dict)
                for r in data
            ):
                raise ValueError("Incident event envelope mismatch")
        if len(data) != part["rows"]:
            raise ValueError("Manifest count mismatch")
        for record in data:
            if not isinstance(record, dict):
                raise ValueError("Object required for business record")
            canonical = (
                record
                if entry["format"] == "csv_v1"
                else {k: value_at(record, v) for k, v in PATHS[entity].items()}
            )
            records.append((canonical, record, part))
            if len(records) > limit:
                raise RuntimeError("File row limit exceeded")
    return records


def spark_records(engine, entity, entry, parts):
    from pyspark.sql import functions as F, types as T

    spark = engine.spark
    paths = [engine.spark_path(p["landing_path"]) for p in parts]

    # Build nested structs from the documented projection, without inference.
    def schema_for(mapping):
        tree = {}
        for path in mapping.values():
            node = tree
            keys = path.split(".")
            for k in keys[:-1]:
                node = node.setdefault(k, {})
            node[keys[-1]] = T.StringType()

        def struct(node):
            return T.StructType(
                [
                    T.StructField(k, struct(v) if isinstance(v, dict) else v, True)
                    for k, v in node.items()
                ]
            )

        return struct(tree)

    if entry["format"] == "csv_v1":
        schema = T.StructType(
            [T.StructField(c, T.StringType()) for c in EXPECTED[entity]]
        )
        frame = (
            spark.read.schema(schema)
            .option("header", True)
            .option("multiLine", True)
            .option("mode", "FAILFAST")
            .option("quote", '"')
            .option("escape", '"')
            .csv(paths)
        )
        frame = frame.withColumn(
            "_source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)
        )
        frame = frame.withColumn(
            "source_payload_json",
            F.to_json(
                F.struct(*[F.col(c) for c in EXPECTED[entity]]),
                {"ignoreNullFields": "false"},
            ),
        )
    elif entry["format"] == "json_api_v1":
        item = schema_for(PATHS[entity])
        pagination = T.StructType(
            [
                T.StructField("page", T.LongType()),
                T.StructField("total_pages", T.LongType()),
                T.StructField("total_records", T.LongType()),
                T.StructField("next_file", T.StringType()),
            ]
        )
        schema = T.StructType(
            [
                T.StructField("schema_version", T.StringType()),
                T.StructField("entity", T.StringType()),
                T.StructField("pagination", pagination),
                T.StructField("data", T.ArrayType(item)),
            ]
        )
        pages = (
            spark.read.schema(schema)
            .option("multiLine", True)
            .option("mode", "FAILFAST")
            .option("allowSingleQuotes", False)
            .option("allowNonNumericNumbers", False)
            .json(paths)
            .withColumn(
                "_source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)
            )
        )
        expected = spark.createDataFrame(
            [
                (
                    p["file"],
                    i + 1,
                    len(parts),
                    entry["rows"],
                    parts[i + 1]["file"] if i + 1 < len(parts) else None,
                    p["rows"],
                )
                for i, p in enumerate(parts)
            ],
            "_source_file STRING, _page LONG, _total_pages LONG, _total_rows LONG, _next STRING, _rows LONG",
        )
        checked = pages.join(expected, "_source_file", "full")
        valid = (
            (F.col("schema_version") == "shipment.api.v1")
            & (F.col("entity") == entity)
            & (F.col("pagination.page") == F.col("_page"))
            & (F.col("pagination.total_pages") == F.col("_total_pages"))
            & (F.col("pagination.total_records") == F.col("_total_rows"))
            & F.col("pagination.next_file").eqNullSafe(F.col("_next"))
            & F.col("data").isNotNull()
            & (F.size("data") == F.col("_rows"))
        )
        if (
            pages.count() != len(parts)
            or checked.where(~F.coalesce(valid, F.lit(False))).limit(1).count()
        ):
            raise ValueError("API page envelope mismatch")
        frame = pages.select("_source_file", F.explode("data").alias("_record"))
        frame = frame.select(
            "_source_file",
            F.to_json("_record", {"ignoreNullFields": "false"}).alias(
                "source_payload_json"
            ),
            *[F.col("_record." + v).alias(k) for k, v in PATHS[entity].items()]
        )
    else:
        schema = schema_for(PATHS[entity])
        schema.add("schema_version", T.StringType())
        schema.add("event_type", T.StringType())
        events = (
            spark.read.schema(schema)
            .option("mode", "FAILFAST")
            .option("allowSingleQuotes", False)
            .option("allowNonNumericNumbers", False)
            .json(paths)
            .withColumn(
                "_source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)
            )
        )
        valid = (
            (F.col("schema_version") == "incident.event.v1")
            & (F.col("event_type") == "incident.upsert")
            & F.col("payload").isNotNull()
        )
        if events.where(~F.coalesce(valid, F.lit(False))).limit(1).count():
            raise ValueError("Incident event envelope mismatch")
        frame = events.select(
            "_source_file",
            F.to_json(
                F.struct(*[F.col(c) for c in schema.fieldNames()]),
                {"ignoreNullFields": "false"},
            ).alias("source_payload_json"),
            *[F.col(v).alias(k) for k, v in PATHS[entity].items()]
        )
    # Only bounded per-file counts reach the driver; business rows remain distributed.
    counts = {
        r["_source_file"]: r["count"]
        for r in frame.groupBy("_source_file").count().collect()
    }
    if counts != {p["file"]: p["rows"] for p in parts if p["rows"] > 0}:
        raise ValueError("Manifest count mismatch")
    metadata = spark.createDataFrame(
        [(p["file"], p["source_path"], p["sha256"]) for p in parts],
        "_source_file STRING, source_path STRING, file_sha256 STRING",
    )
    return frame.join(metadata, "_source_file", "left").drop("_source_file")
