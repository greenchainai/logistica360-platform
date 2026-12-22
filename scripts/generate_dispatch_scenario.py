"""Optional synthetic dispatch-only delta; never edits the 66 original CSV.

This extends the known generator rule dispatch=created+1 day for an ML demo.
It must not be used to infer missing events in a real operational source.
"""

import argparse, csv, hashlib, json, sys
from pathlib import Path
from datetime import datetime, timedelta

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from logistica360 import ENTITIES, EXPECTED


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    p.add_argument("--output", type=Path, default=Path("build/dispatch_scenario"))
    a = p.parse_args()
    if a.output.exists() and any(a.output.iterdir()):
        p.error("Choose an empty output directory")
    cfg = json.loads((a.root / "config/config.local.example.json").read_text())
    latest = {}
    for path in cfg["export_paths"]:
        with (a.root / path / "shipments.csv").open() as f:
            for row in csv.DictReader(f):
                old = latest.get(row["shipment_id"])
                if old is None or row["updated_at"] > old["updated_at"]:
                    latest[row["shipment_id"]] = row
    cutoff = datetime(2026, 10, 21)
    version = cutoff - timedelta(hours=1)
    changes = []
    for row in sorted(latest.values(), key=lambda x: x["shipment_id"]):
        if (
            row["shipment_status"] == "PLANNED"
            and not row["dispatch_at"]
            and not row["actual_delivery_at"]
        ):
            dispatch = datetime.fromisoformat(row["created_at"]) + timedelta(days=1)
            if dispatch <= version:
                changes.append(
                    {
                        **row,
                        "dispatch_at": dispatch.isoformat(timespec="seconds"),
                        "shipment_status": "IN_TRANSIT",
                        "updated_at": version.isoformat(timespec="seconds"),
                    }
                )
    a.output.mkdir(parents=True, exist_ok=True)
    files = []
    for entity in ENTITIES:
        path = a.output / (entity + ".csv")
        rows = changes if entity == "shipments" else []
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=EXPECTED[entity])
            w.writeheader()
            w.writerows(rows)
        files.append(
            {
                "file": path.name,
                "rows": len(rows),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    (a.output / "manifest.json").write_text(
        json.dumps(
            {
                "export_completed_at": cutoff.isoformat(timespec="seconds"),
                "timezone": "Europe/Madrid",
                "mode": "delta_upsert",
                "scenario": "SYNTHETIC_DISPATCH_DEMO_NOT_A_REAL_EVENT_INFERENCE",
                "files": files,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(
        json.dumps(
            {
                "synthetic_dispatched": len(changes),
                "cutoff": cutoff.isoformat(),
                "original_csv_modified": False,
            }
        )
    )


if __name__ == "__main__":
    main()
