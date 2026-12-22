"""Optional source adapter. Silver, incremental Gold and MERGE reuse the core."""

import csv, io, json, hashlib, re
from pathlib import Path
from logistica360 import Engine, digest, now, zero_metrics, EXPECTED
from fabric_pipeline import FabricEngine
from source_formats import (
    validate_manifest,
    entry_for,
    land,
    local_records,
    spark_records,
)


def effective_config(cfg):
    cfg = dict(cfg)
    root = Path(__file__).parent
    adapter_hash = digest(
        {
            n: hashlib.sha256((root / n).read_bytes()).hexdigest()
            for n in ["multiformat_engine.py", "source_formats.py"]
        }
    )
    cfg["adapter_code_hash"] = adapter_hash
    declared = cfg.get("declared_code_version", cfg.get("code_version", "2.1.0"))
    cfg["declared_code_version"] = declared
    cfg["code_version"] = declared + "+formats." + adapter_hash[:16]
    return cfg


class MixedSource:
    def manifest(self, path):
        path = path.rstrip("/")
        if path not in self._manifest_cache:
            name = self.cfg.get("manifest_name", "manifest.multiformat.json")
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
                raise ValueError("Unsafe manifest filename")
            raw = self.source.read(path + "/" + name)
            manifest = json.loads(raw)
            validate_manifest(manifest)
            batch = digest(
                {"path": path, "manifest": manifest, "revision": self.source.revision}
            )
            self._manifest_cache[path] = (manifest, batch, raw)
        return self._manifest_cache[path][:2]

    def bronze(self, entity, path):
        manifest, batch = self.manifest(path)
        entry = entry_for(manifest, entity)

        def work():
            if self.checkpoint_exists("bronze", entity, batch):
                return {"status": "SKIPPED"}
            parts = land(self, path, batch, entry)
            if getattr(self, "spark", None) is None:
                records = local_records(entity, entry, parts, self.limit)
                rows = []
                for i, (canonical, original, part) in enumerate(records, 1):
                    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True)
                    rows.append(
                        {
                            "_row_id": digest([batch, entity, i]),
                            "batch_id": batch,
                            "row_number": i,
                            "source_path": part["source_path"],
                            "file_sha256": part["sha256"],
                            "source_revision": self.source.revision,
                            "source_format": entry["format"],
                            "source_payload_json": json.dumps(
                                original, ensure_ascii=False, sort_keys=True
                            ),
                            "ingested_at": now(),
                            "payload_json": payload,
                            "_content_hash": digest([batch, entity, i, payload]),
                        }
                    )
                metrics = self.store.merge("bronze." + entity, rows, ["_row_id"])
                count = len(rows)
            else:
                from pyspark.sql import functions as F

                frame = spark_records(self, entity, entry, parts).persist()
                try:
                    count = frame.count()
                    payload = F.to_json(
                        F.struct(*[F.col(c) for c in EXPECTED[entity]]),
                        {"ignoreNullFields": "false"},
                    )
                    bronze = (
                        frame.select(
                            "source_path",
                            "file_sha256",
                            "source_payload_json",
                            payload.alias("payload_json"),
                        )
                        .withColumn("batch_id", F.lit(batch))
                        .withColumn("source_revision", F.lit(self.source.revision))
                        .withColumn("source_format", F.lit(entry["format"]))
                        .withColumn("ingested_at", F.lit(now()))
                        .withColumn("_raw_hash", F.sha2("payload_json", 256))
                    )
                    table = "bronze." + entity
                    exists = self.store.exists(table)
                    prior = (
                        self.spark.table(table)
                        .where(F.col("batch_id") == batch)
                        .count()
                        if exists
                        else 0
                    )
                    writer = bronze.write.format("delta").mode("overwrite")
                    writer = (
                        writer.option("replaceWhere", f"batch_id = '{batch}'")
                        if exists
                        else writer.partitionBy("batch_id")
                    )
                    writer.saveAsTable(table)
                    metrics = zero_metrics()
                    metrics.update(
                        rows_inserted=count if not prior else 0,
                        rows_updated=count if prior else 0,
                    )
                finally:
                    frame.unpersist()
            for part in parts:
                row = {
                    "registry_id": digest([batch, entity, part["file"]]),
                    "batch_id": batch,
                    "entity": entity,
                    "source_path": part["source_path"],
                    "file_sha256": part["sha256"],
                    "source_revision": self.source.revision,
                    "row_count": part["rows"],
                }
                row["_content_hash"] = digest(row)
                self.store.merge("control.file_registry", [row], ["registry_id"])
            return dict(
                rows_received=count,
                rows_valid=count,
                rows_rejected=0,
                rows_deduplicated=0,
                rows_written=metrics["rows_inserted"]
                + metrics["rows_updated"]
                + metrics["rows_metadata_updated"],
                rows_target_total=self.store.count("bronze." + entity),
                **metrics,
            )

        result = self.audit("bronze", entity, batch, path, work)
        if result.get("status") != "SKIPPED":
            self.checkpoint("bronze", entity, batch)
        return batch


class LocalMixedEngine(MixedSource, Engine):
    pass


class SparkMixedEngine(MixedSource, FabricEngine):
    pass


def multiformat_engine(cfg, spark=None):
    cfg = effective_config(cfg)
    return LocalMixedEngine(cfg) if spark is None else SparkMixedEngine(cfg, spark)
