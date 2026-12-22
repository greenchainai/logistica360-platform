"""CPU tests: actual training, reload, approval, inference and replay."""

import csv, importlib.util, json, math, sys, tempfile, unittest, shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
from ml_pipeline import FEATURES, FEATURE_VERSION, sha_file


@unittest.skipUnless(
    importlib.util.find_spec("torch") and importlib.util.find_spec("sklearn"),
    "Install CPU ML dependencies",
)
class MLTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from ml_pipeline import train, approve

        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.features = cls.root / "features.csv"
        columns = [
            "shipment_id",
            "order_id",
            "feature_as_of",
            "source_updated_at",
            "split",
            "late_label",
        ] + FEATURES
        with cls.features.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=columns)
            w.writeheader()
            for i in range(260):
                split = (
                    "train"
                    if i < 160
                    else "validation" if i < 200 else "test" if i < 240 else "pending"
                )
                row = dict(
                    shipment_id=f"S{i}",
                    order_id=f"O{i}",
                    feature_as_of="2026-01-01T10:00:00+00:00",
                    source_updated_at="2026-01-01T10:00:00+00:00",
                    split=split,
                    late_label="" if split == "pending" else i % 2,
                )
                row.update(
                    dict(
                        zip(
                            FEATURES,
                            [math.log1p(i + 1), 1.0, 2.0, 48.0, 0.0, 1.0, float(i % 2)],
                        )
                    )
                )
                w.writerow(row)
        cls.manifest = cls.features.with_suffix(".manifest.json")
        cls.manifest.write_text(
            json.dumps(
                {
                    "feature_version": FEATURE_VERSION,
                    "features": FEATURES,
                    "features_sha256": sha_file(cls.features),
                }
            )
        )
        cls.model = cls.root / "candidate"
        cls.result = train(cls.features, cls.model, epochs=3)
        approve(
            cls.model,
            cls.result["weights_sha256"],
            "Synthetic fixture approval; no production release",
        )

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_architecture_and_saved_model(self):
        self.assertEqual(self.result["parameters"], 273)
        self.assertEqual(self.result["metrics"]["rows"], 40)
        self.assertTrue((self.model / "learning_curve.png").is_file())

    def test_inference_and_replay(self):
        from ml_pipeline import score

        db = self.root / "scores.db"
        a = score(self.features, self.model, db)
        b = score(self.features, self.model, db)
        self.assertEqual(a["rows_scored"], 20)
        self.assertEqual(b["rows_inserted"], 0)
        self.assertEqual(b["rows_updated"], 0)

    def test_corrupted_weights_block_scoring(self):
        from ml_pipeline import score

        target = self.root / "corrupted"
        shutil.copytree(self.model, target)
        (target / "weights.pt").write_bytes(b"bad")
        with self.assertRaises(ValueError):
            score(self.features, target, self.root / "bad.db")

    def test_missing_approval_blocks_scoring(self):
        from ml_pipeline import score

        target = self.root / "unapproved"
        shutil.copytree(self.model, target)
        (target / "approval.json").unlink()
        with self.assertRaises(FileNotFoundError):
            score(self.features, target, self.root / "bad.db")

    def test_changed_dataset_blocked(self):
        from ml_pipeline import score

        target = self.root / "changed.csv"
        target.write_bytes(self.features.read_bytes() + b"\n")
        target.with_suffix(".manifest.json").write_bytes(self.manifest.read_bytes())
        with self.assertRaises(ValueError):
            score(target, self.model, self.root / "bad.db")

    def test_empty_eligible_population(self):
        from ml_pipeline import score

        target = self.root / "empty.csv"
        with self.features.open() as f:
            reader = csv.DictReader(f)
            rows = [r for r in reader if r["split"] != "pending"]
            cols = reader.fieldnames
        with target.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=cols)
            writer.writeheader()
            writer.writerows(rows)
        m = json.loads(self.manifest.read_text())
        m["features_sha256"] = sha_file(target)
        target.with_suffix(".manifest.json").write_text(json.dumps(m))
        self.assertEqual(
            score(target, self.model, self.root / "empty.db")["rows_scored"], 0
        )
