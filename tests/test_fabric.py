"""Opt-in local Spark/Delta checks; Fabric remains a separate acceptance gate."""

import os, sys, tempfile, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))


@unittest.skipUnless(
    os.environ.get("LOGISTICA_SPARK_TESTS") == "1",
    "Opt-in local Spark/Delta integration",
)
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.tmp = tempfile.TemporaryDirectory()
        builder = (
            SparkSession.builder.master("local[2]")
            .appName("logistica360-integration")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.sql.warehouse.dir", cls.tmp.name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        jars = os.environ.get("LOGISTICA_DELTA_JARS")
        if jars:
            builder = builder.config("spark.jars", jars)
        else:
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
        cls.spark = builder.getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")
        cls.spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def test_delta_version_metadata_and_conflict(self):
        from datetime import datetime
        from fabric_pipeline import merge_delta

        schema = "id STRING, updated_at TIMESTAMP, value INT, _content_hash STRING"
        make = lambda hour, value, hash: self.spark.createDataFrame(
            [("A", datetime(2026, 1, 1, hour), value, hash)], schema
        )
        table = "silver.merge_fixture"
        self.assertEqual(
            merge_delta(self.spark, table, make(10, 1, "h1"), ["id"], True)[
                "rows_inserted"
            ],
            1,
        )
        result = merge_delta(self.spark, table, make(12, 1, "h1"), ["id"], True)
        self.assertEqual(result["rows_metadata_updated"], 1)
        self.assertEqual(result["rows_updated"], 0)
        self.assertEqual(
            merge_delta(self.spark, table, make(11, 2, "h2"), ["id"], True)[
                "rows_stale"
            ],
            1,
        )
        with self.assertRaises(RuntimeError):
            merge_delta(self.spark, table, make(12, 2, "h2"), ["id"], True)

    def test_native_type_conversion(self):
        import json
        from logistica360 import EXPECTED
        from fabric_pipeline import FabricEngine

        raw = {c: None for c in EXPECTED["order_lines"]}
        raw.update(
            order_id="O1",
            line_number="1",
            product_code="P1",
            quantity="-2",
            unit_price="5.00",
            discount_pct="0",
            unit_weight_kg="1",
            created_at="2026-01-01T10:00:00",
            updated_at="2026-01-01T12:00:00",
        )
        df = self.spark.createDataFrame(
            [(json.dumps(raw), "f", "b")],
            "payload_json STRING, source_path STRING, batch_id STRING",
        )
        engine = object.__new__(FabricEngine)
        result = engine.typed("order_lines", df).first()
        self.assertIn("INVALID_RANGE:quantity", result["_errors"])
        from pyspark.sql import functions as F

        hour = (
            engine.typed("order_lines", df)
            .select(F.date_format("updated_at", "HH").alias("h"))
            .first()["h"]
        )
        self.assertEqual(hour, "11")

    def test_incremental_plan_and_gold_dependency_scopes(self):
        import json
        from scripts.smoke_spark_pipeline import synthetic_fixture
        from fabric_pipeline import FabricEngine, hash_content, merge_delta
        from incremental import distributed_plan, distributed_scopes
        from logistica360 import ENTITIES, EXPECTED, GOLD_KEYS
        from pyspark.sql import functions as F

        spark = self.spark
        spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
        engine = object.__new__(FabricEngine)
        engine.spark = spark
        engine.cfg = json.loads((ROOT / "config/config.local.example.json").read_text())
        engine.cfg["landing_root"] = str(Path(self.tmp.name) / "landing")
        select = synthetic_fixture(ROOT)

        def typed(entity, rows):
            raw = spark.createDataFrame(
                [(json.dumps(r), "fixture", "test") for r in rows],
                "payload_json STRING, source_path STRING, batch_id STRING",
            )
            result = engine.typed(entity, raw).select(*EXPECTED[entity])
            return hash_content(
                result, [c for c in EXPECTED[entity] if c != "updated_at"]
            )

        for entity in ENTITIES:
            typed(entity, select[entity]).write.format("delta").mode(
                "overwrite"
            ).saveAsTable("silver." + entity)
        for table in GOLD_KEYS:
            source = engine.build_gold(table)
            hash_content(source, source.columns).write.format("delta").mode(
                "overwrite"
            ).saveAsTable("gold." + table)
        changed = dict(select["orders"][0])
        changed["client_id"] = next(
            c["client_id"]
            for c in select["clients"]
            if c["client_id"] != changed["client_id"]
        )
        changed["updated_at"] = "2026-10-10T12:00:00"
        source = typed("orders", [changed])
        batch = "scope-fixture"
        for entity in ENTITIES:
            candidate = (
                source
                if entity == "orders"
                else spark.table("silver." + entity).limit(0)
            )
            distributed_plan(engine, entity, batch, candidate)
        merge_delta(spark, "silver.orders", source, ["order_id"], True)
        recovered = distributed_plan(engine, "orders", batch, source)
        self.assertEqual(recovered.where("_plan_action='UPDATE'").count(), 1)
        scopes = distributed_scopes(engine, batch)
        self.assertLess(scopes["order_lines"].count(), len(select["order_lines"]))
        self.assertEqual(scopes["clients"].count(), 0)
        for table in GOLD_KEYS:
            candidate = engine.build_gold(table, scopes)
            metrics = merge_delta(
                spark,
                "gold." + table,
                hash_content(candidate, candidate.columns),
                GOLD_KEYS[table],
            )
            full = engine.build_gold(table)
            actual = spark.table("gold." + table).select(*full.columns)
            self.assertEqual(full.exceptAll(actual).limit(1).count(), 0, table)
            self.assertEqual(actual.exceptAll(full).limit(1).count(), 0, table)
            if table in ["dim_client", "dim_carrier", "dim_product", "dim_date"]:
                self.assertEqual(metrics["rows_updated"], 0)
