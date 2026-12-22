"""Opt-in JSON/JSONL distributed decoder parity, including empty inputs."""

import json, os, sys, tempfile, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))


@unittest.skipUnless(
    os.environ.get("LOGISTICA_SPARK_TESTS") == "1", "Opt-in local Spark"
)
class FormatSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.tmp = tempfile.TemporaryDirectory()
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("json-decoder-parity")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def engine(self):
        from multiformat_engine import SparkMixedEngine
        from logistica360 import LocalSource

        engine = object.__new__(SparkMixedEngine)
        engine.spark = self.spark
        engine.cfg = {"landing_root": str(Path(self.tmp.name) / "landing")}
        engine.source = LocalSource(ROOT)
        engine._manifest_cache = {}
        return engine

    def test_full_json_jsonl_projection_equals_csv(self):
        from logistica360 import EXPECTED
        from source_formats import entry_for, land, spark_records
        from pyspark.sql import types as T

        engine = self.engine()
        folder = "data/raw/initial"
        manifest, batch = engine.manifest(folder)
        for entity in ["shipments", "incidents"]:
            entry = entry_for(manifest, entity)
            parts = land(engine, folder, batch, entry)
            actual = spark_records(engine, entity, entry, parts).select(
                *EXPECTED[entity]
            )
            schema = T.StructType(
                [T.StructField(c, T.StringType()) for c in EXPECTED[entity]]
            )
            expected = (
                self.spark.read.schema(schema)
                .option("header", True)
                .option("multiLine", True)
                .option("quote", '"')
                .option("escape", '"')
                .csv(str(ROOT / folder / (entity + ".csv")))
            )
            self.assertEqual(actual.count(), entry["rows"])
            self.assertEqual(actual.exceptAll(expected).limit(1).count(), 0, entity)
            self.assertEqual(expected.exceptAll(actual).limit(1).count(), 0, entity)

    def test_empty_jsonl_and_nullable_shipments(self):
        from source_formats import entry_for, land, spark_records
        from pyspark.sql import functions as F

        engine = self.engine()
        folder = "data/raw/scenarios/dispatch_2026-10-21/export_001"
        manifest, batch = engine.manifest(folder)
        incidents = entry_for(manifest, "incidents")
        empty = spark_records(
            engine, "incidents", incidents, land(engine, folder, batch, incidents)
        )
        self.assertEqual(empty.count(), 0)
        self.assertIn("incident_id", empty.columns)
        ships = entry_for(manifest, "shipments")
        frame = spark_records(
            engine, "shipments", ships, land(engine, folder, batch, ships)
        )
        self.assertEqual(frame.count(), 732)
        self.assertEqual(
            frame.where(F.col("actual_delivery_at").isNotNull()).count(), 0
        )


if __name__ == "__main__":
    unittest.main()
