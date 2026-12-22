"""Parity against all CSV publications, physical provenance and fail-closed input."""

import csv, hashlib, json, sys, tempfile, unittest, shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
from logistica360 import Engine, ENTITIES, GOLD_KEYS, normalize, content_digest
from multiformat_engine import multiformat_engine
from source_formats import validate_manifest, entry_for, local_records, strict_json


class FormatContractTests(unittest.TestCase):
    def test_all_json_and_jsonl_rows_equal_csv(self):
        folders = (
            [ROOT / "data/raw/initial"]
            + sorted((ROOT / "data/raw/daily").glob("*/export_*"))
            + sorted((ROOT / "data/raw/scenarios").glob("*/export_*"))
        )
        self.assertEqual(len(folders), 12)
        for folder in folders:
            manifest = json.loads((folder / "manifest.multiformat.json").read_text())
            validate_manifest(manifest)
            for entity in ["shipments", "incidents"]:
                entry = entry_for(manifest, entity)
                parts = []
                for part in entry["parts"]:
                    raw = (folder / part["file"]).read_bytes()
                    self.assertEqual(hashlib.sha256(raw).hexdigest(), part["sha256"])
                    parts.append({**part, "raw": raw})
                actual = local_records(entity, entry, parts)
                with (folder / (entity + ".csv")).open(
                    newline="", encoding="utf-8-sig"
                ) as handle:
                    expected = list(csv.DictReader(handle))
                self.assertEqual(len(actual), len(expected))
                self.assertEqual(
                    [normalize(entity, r)[0] for r in expected],
                    [normalize(entity, r[0])[0] for r in actual],
                    str(folder),
                )

    def test_missing_page_and_traversal_rejected(self):
        original = json.loads(
            (ROOT / "data/raw/initial/manifest.multiformat.json").read_text()
        )
        broken = json.loads(json.dumps(original))
        entry_for(broken, "shipments")["parts"][0]["file"] = "../escape.json"
        with self.assertRaises(ValueError):
            validate_manifest(broken)
        entry = entry_for(original, "shipments")
        parts = [
            {**x, "raw": (ROOT / "data/raw/initial" / x["file"]).read_bytes()}
            for x in entry["parts"]
        ][:-1]
        with self.assertRaises(ValueError):
            local_records("shipments", entry, parts)

    def test_duplicate_keys_and_invalid_constants_rejected(self):
        for text in ['{"x":1,"x":2}', '{"x":NaN}', '{"x":Infinity}']:
            with self.assertRaises(ValueError):
                strict_json(text)

    def test_unknown_api_version_rejected(self):
        manifest = json.loads(
            (ROOT / "data/raw/initial/manifest.multiformat.json").read_text()
        )
        entry = entry_for(manifest, "shipments")
        parts = [
            {**x, "raw": (ROOT / "data/raw/initial" / x["file"]).read_bytes()}
            for x in entry["parts"]
        ]
        page = json.loads(parts[0]["raw"])
        page["schema_version"] = "shipment.api.v9"
        parts[0]["raw"] = json.dumps(page).encode()
        with self.assertRaises(ValueError):
            local_records("shipments", entry, parts)


class MixedPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.folder = Path(cls.tmp.name)
        base = json.loads((ROOT / "config/config.local.example.json").read_text())
        cls.engines = []
        for name, factory in [("csv", Engine), ("mixed", multiformat_engine)]:
            cfg = {
                **base,
                "local_source_root": str(ROOT),
                "sqlite_path": str(cls.folder / (name + ".db")),
                "landing_root": str(cls.folder / name / "landing"),
            }
            engine = factory(cfg)
            cls.engines.append(engine)
            for path in cfg["export_paths"]:
                engine.run(path)
        cls.csv, cls.mixed = cls.engines

    @classmethod
    def tearDownClass(cls):
        for engine in cls.engines:
            engine.store.close()
        cls.tmp.cleanup()

    def test_silver_and_gold_exact_content_parity(self):
        for layer, names in [("silver", ENTITIES), ("gold", GOLD_KEYS)]:
            for name in names:
                strip = lambda row: {
                    k: v for k, v in row.items() if not k.startswith("_")
                }
                actual = [strip(r) for r in self.mixed.store.read(layer + "." + name)]
                expected = [strip(r) for r in self.csv.store.read(layer + "." + name)]
                sort = lambda rows: sorted(json.dumps(r, sort_keys=True) for r in rows)
                self.assertEqual(sort(expected), sort(actual), layer + "." + name)
                self.assertEqual(
                    sorted(
                        r["_content_hash"]
                        for r in self.csv.store.read(layer + "." + name)
                    ),
                    sorted(
                        r["_content_hash"]
                        for r in self.mixed.store.read(layer + "." + name)
                    ),
                )

    def test_replay_zero_business_writes(self):
        cfg = dict(self.mixed.cfg)
        engine = multiformat_engine(cfg)
        self.assertEqual(engine.cfg["code_version"], self.mixed.cfg["code_version"])
        try:
            for path in cfg["export_paths"]:
                engine.run(path)
            terminal = [
                r
                for r in engine.store.read(
                    "control.load_audit", {"run_id": engine.run_id}
                )
                if r["status"] != "RUNNING"
            ]
            self.assertTrue(terminal)
            self.assertTrue(all(r["status"] == "SKIPPED" for r in terminal))
        finally:
            engine.store.close()

    def test_landing_and_registry_preserve_each_page(self):
        folder = "data/raw/initial"
        manifest, batch = self.mixed.manifest(folder)
        registry = self.mixed.store.read("control.file_registry", {"batch_id": batch})
        self.assertEqual(len(registry), sum(len(e["parts"]) for e in manifest["files"]))
        for entry in manifest["files"]:
            for part in entry["parts"]:
                landed = Path(self.mixed.cfg["landing_root"]) / batch / part["file"]
                self.assertEqual(
                    landed.read_bytes(), (ROOT / folder / part["file"]).read_bytes()
                )
        row = self.mixed.store.read("bronze.shipments")[0]
        self.assertEqual(row["source_format"], "json_api_v1")
        self.assertIn("route", json.loads(row["source_payload_json"]))

    def test_audit_accounting_and_expected_reject(self):
        for r in self.mixed.store.read("control.load_audit"):
            if r["status"] == "SUCCESS":
                self.assertEqual(
                    r["rows_received"],
                    sum(
                        r[k]
                        for k in [
                            "rows_rejected",
                            "rows_deduplicated",
                            "rows_inserted",
                            "rows_updated",
                            "rows_unchanged",
                            "rows_stale",
                        ]
                    ),
                )
                self.assertEqual(
                    r["rows_written"],
                    r["rows_inserted"] + r["rows_updated"] + r["rows_metadata_updated"],
                )
        self.assertEqual(self.mixed.store.count("control.quality_rejects"), 1)

    def test_corrupt_json_cannot_confirm_bronze(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            publication = root / "input"
            publication.mkdir()
            source = ROOT / "data/raw/initial"
            manifest = json.loads((source / "manifest.multiformat.json").read_text())
            (publication / "manifest.multiformat.json").write_text(json.dumps(manifest))
            entry = entry_for(manifest, "shipments")
            for part in entry["parts"]:
                shutil.copyfile(source / part["file"], publication / part["file"])
            (publication / entry["file"]).write_text('{"broken":true}')
            cfg = {
                **self.mixed.cfg,
                "code_version": "2.1.0",
                "local_source_root": str(root),
                "sqlite_path": str(root / "test.db"),
                "landing_root": str(root / "landing"),
            }
            engine = multiformat_engine(cfg)
            try:
                with self.assertRaises(ValueError):
                    engine.bronze("shipments", "input")
                self.assertEqual(engine.store.count("control.watermarks"), 0)
            finally:
                engine.store.close()


if __name__ == "__main__":
    unittest.main()
