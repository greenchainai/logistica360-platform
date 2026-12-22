"""Self-contained local acceptance tests. No pre-created database is required."""

import json, sys, tempfile, time, unittest, hashlib, shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
from logistica360 import Engine, SQLiteStore, normalize, content_digest
from data_validation import validate_raw


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.cfg = json.loads((ROOT / "config/config.local.example.json").read_text())
        cls.cfg.update(
            local_source_root=str(ROOT),
            sqlite_path=str(cls.root / "reference.db"),
            landing_root=str(cls.root / "landing"),
        )
        started = time.perf_counter()
        cls.engine = Engine(cls.cfg)
        for path in cls.cfg["export_paths"]:
            cls.engine.run(path)
        cls.elapsed = time.perf_counter() - started

    @classmethod
    def tearDownClass(cls):
        cls.engine.store.close()
        cls.tmp.cleanup()

    def test_raw_integrity_and_expected_anomalies(self):
        r = validate_raw(ROOT)
        self.assertEqual(r["csv_files"], 66)
        self.assertEqual(r["raw_rejected"], 1)
        self.assertEqual(r["exact_duplicates"], 1)

    def test_final_counts(self):
        for entity, count in {
            "clients": 1050,
            "carriers": 30,
            "orders": 11000,
            "order_lines": 27572,
            "shipments": 13215,
            "incidents": 1939,
        }.items():
            self.assertEqual(self.engine.store.count("silver." + entity), count)
        self.assertEqual(self.engine.store.count("gold.dim_date"), 381)

    def test_accounting(self):
        for row in self.engine.store.read("control.load_audit"):
            if row["status"] == "SUCCESS":
                self.assertEqual(
                    row["rows_received"],
                    sum(
                        row[k]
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
                    row["rows_written"],
                    row["rows_inserted"]
                    + row["rows_updated"]
                    + row["rows_metadata_updated"],
                )
                self.assertLessEqual(
                    row["rows_metadata_updated"], row["rows_unchanged"]
                )

    def test_reconciliation(self):
        db = self.engine.store.db
        expected = db.execute(
            "SELECT SUM(line_amount(quantity,unit_price,discount_pct)) FROM silver_order_lines"
        ).fetchone()[0]
        actual = db.execute(
            "SELECT SUM(line_amount) FROM gold_fact_order_line"
        ).fetchone()[0]
        self.assertAlmostEqual(expected, actual, places=2)
        for fact, entity in [
            ("fact_order_line", "order_lines"),
            ("fact_shipment", "shipments"),
            ("fact_incident", "incidents"),
        ]:
            self.assertEqual(
                self.engine.store.count("gold." + fact),
                self.engine.store.count("silver." + entity),
            )

    def test_calendar_contiguous(self):
        from datetime import date

        rows = self.engine.store.db.execute(
            "SELECT date FROM gold_dim_date ORDER BY date"
        ).fetchall()
        for left, right in zip(rows, rows[1:]):
            self.assertEqual(
                (date.fromisoformat(right[0]) - date.fromisoformat(left[0])).days, 1
            )

    def test_incremental_gold_matches_full_reconstruction(self):
        from logistica360 import GOLD_KEYS, digest

        for table, keys in GOLD_KEYS.items():
            expected = self.engine.build_gold(table)
            for row in expected:
                for col in [
                    "order_date",
                    "requested_delivery_date",
                    "dispatch_at",
                    "planned_delivery_at",
                    "actual_delivery_at",
                    "incident_at",
                ]:
                    if col in row:
                        row[
                            col.replace("_at", "").replace("_date", "") + "_date_key"
                        ] = (
                            int(str(row[col])[:10].replace("-", ""))
                            if row[col]
                            else None
                        )
                row["_content_hash"] = digest(row)
            actual = self.engine.store.read("gold." + table)
            identity = lambda row: tuple(row[k] for k in keys)
            self.assertEqual(
                {identity(r): r for r in expected},
                {identity(r): r for r in actual},
                table,
            )

    def test_gold_candidate_reduction(self):
        rows = [
            r
            for r in self.engine.store.read("control.load_audit")
            if r["layer"] == "gold" and r["status"] == "SUCCESS"
        ]
        candidates = sum(r["rows_received"] for r in rows)
        full = sum(r["rows_target_total"] for r in rows)
        self.assertLess(candidates, full * 0.6)

    def test_plan_survives_silver_commit(self):
        from incremental import local_plan, read_local_plan
        from types import SimpleNamespace

        with tempfile.TemporaryDirectory() as temp:
            store = SQLiteStore(str(Path(temp) / "test.db"))
            engine = SimpleNamespace(
                cfg={**self.cfg, "landing_root": str(Path(temp) / "landing")},
                store=store,
            )
            old = {
                "client_id": "X",
                "client_name": "Before",
                "updated_at": "2026-10-10T00:00:00",
            }
            old["_content_hash"] = content_digest(old)
            new = {**old, "client_name": "After", "updated_at": "2026-10-11T00:00:00"}
            new["_content_hash"] = content_digest(new)
            try:
                store.merge("silver.clients", [old], ["client_id"], True)
                before = local_plan(engine, "clients", "recovery-test", [new])
                self.assertEqual(before["records"][0]["_plan_action"], "UPDATE")
                store.merge("silver.clients", [new], ["client_id"], True)
                after = local_plan(engine, "clients", "recovery-test", [new])
                self.assertEqual(before, after)
                self.assertEqual(
                    read_local_plan(engine, "clients", "recovery-test")[0][
                        "_plan_action"
                    ],
                    "UPDATE",
                )
                with self.assertRaises(ValueError):
                    local_plan(engine, "clients", "recovery-test", [old])
            finally:
                store.close()

    def test_replay(self):
        before = self.engine.store.count("bronze.shipments")
        again = Engine(self.cfg)
        try:
            for path in self.cfg["export_paths"]:
                again.run(path)
            self.assertEqual(before, again.store.count("bronze.shipments"))
            terminal = [
                r
                for r in again.store.read(
                    "control.load_audit", {"run_id": again.run_id}
                )
                if r["status"] != "RUNNING"
            ]
            self.assertTrue(terminal)
            self.assertTrue(all(r["status"] == "SKIPPED" for r in terminal))
        finally:
            again.store.close()

    def test_one_quality_reject(self):
        self.assertEqual(self.engine.store.count("control.quality_rejects"), 1)


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = SQLiteStore(str(Path(self.temp.name) / "db"))

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def row(self, id="A", version="10", value=1, active=True):
        r = dict(id=id, updated_at=version, value=value, is_active=active)
        r["_content_hash"] = content_digest(r)
        return r

    def test_metadata_then_stale(self):
        self.store.merge("silver.t", [self.row()], ["id"], True)
        m = self.store.merge("silver.t", [self.row(version="12")], ["id"], True)
        self.assertEqual(m["rows_updated"], 0)
        self.assertEqual(m["rows_metadata_updated"], 1)
        self.assertEqual(m["rows_unchanged"], 1)
        m = self.store.merge(
            "silver.t", [self.row(version="11", value=2)], ["id"], True
        )
        self.assertEqual(m["rows_stale"], 1)
        self.assertEqual(self.store.read("silver.t")[0]["updated_at"], "12")

    def test_conflict_does_not_partially_write(self):
        self.store.merge("silver.t", [self.row()], ["id"], True)
        with self.assertRaises(RuntimeError):
            self.store.merge(
                "silver.t", [self.row(id="B"), self.row(value=2)], ["id"], True
            )
        self.assertEqual(self.store.count("silver.t"), 1)

    def test_soft_delete_and_replay(self):
        self.store.merge("silver.t", [self.row()], ["id"], True)
        m = self.store.merge(
            "silver.t", [self.row(version="12", active=False)], ["id"], True
        )
        self.assertEqual(m["rows_soft_deleted"], 1)
        self.assertEqual(m["rows_deleted"], 0)
        m = self.store.merge(
            "silver.t", [self.row(version="12", active=False)], ["id"], True
        )
        self.assertEqual(m["rows_updated"], 0)

    def test_duplicate_keys(self):
        with self.assertRaises(ValueError):
            self.store.merge("silver.t", [self.row(), self.row()], ["id"], True)

    def test_null_keys(self):
        with self.assertRaises(ValueError):
            self.store.merge("silver.t", [self.row(id=None)], ["id"], True)

    def test_invalid_decimal_and_quantity(self):
        _, errors = normalize(
            "order_lines",
            {
                "order_id": "X",
                "line_number": "1",
                "quantity": "-1",
                "unit_price": "nan",
                "discount_pct": "999",
                "unit_weight_kg": "x",
            },
        )
        self.assertIn("INVALID_TYPE:unit_price", errors)
        self.assertIn("INVALID_RANGE:quantity", errors)

    def test_empty_source_keeps_target(self):
        self.store.merge("silver.t", [self.row()], ["id"])
        self.store.merge("silver.t", [], ["id"])
        self.assertEqual(self.store.count("silver.t"), 1)


class TransportTests(unittest.TestCase):
    def test_corrupt_file_leaves_no_checkpoint(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            shutil.copytree(ROOT / "data/raw/initial", root / "raw")
            (root / "raw/clients.csv").write_text("tampered")
            cfg = dict(
                source_mode="local",
                local_source_root=str(root),
                sqlite_path=str(root / "db"),
                landing_root=str(root / "landing"),
            )
            e = Engine(cfg)
            try:
                with self.assertRaises(ValueError):
                    e.bronze("clients", "raw")
                self.assertEqual(e.store.count("control.watermarks"), 0)
                self.assertEqual(
                    e.store.read("control.load_audit")[-1]["status"], "FAILED"
                )
            finally:
                e.store.close()

    def test_source_path_escape(self):
        from logistica360 import LocalSource

        with self.assertRaises(ValueError):
            LocalSource(ROOT).read("../escape.csv")


if __name__ == "__main__":
    unittest.main()
