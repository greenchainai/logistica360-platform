"""Validate file hashes, pagination, envelopes and canonical equivalence to CSV."""

import argparse, csv, hashlib, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from source_formats import validate_manifest, local_records
from logistica360 import normalize


def validate(root, include_scenarios=False):
    root = Path(root)
    folders = [root / "data/raw/initial"] + sorted(
        (root / "data/raw/daily").glob("*/export_*")
    )
    if include_scenarios:
        folders += sorted((root / "data/raw/scenarios").glob("*/export_*"))
    report = {
        "publications": [],
        "source_files": {"csv": 0, "json_api_pages": 0, "jsonl": 0},
        "rows": {"shipments": 0, "incidents": 0},
        "canonical_projection_equals_csv": True,
    }
    for folder in folders:
        manifest = json.loads((folder / "manifest.multiformat.json").read_text())
        validate_manifest(manifest)
        for entry in manifest["files"]:
            entity = entry["entity"]
            parts = []
            for part in entry["parts"]:
                raw = (folder / part["file"]).read_bytes()
                if hashlib.sha256(raw).hexdigest() != part["sha256"]:
                    raise ValueError("SHA256 mismatch")
                parts.append({**part, "raw": raw})
            records = local_records(entity, entry, parts)
            with (folder / (entity + ".csv")).open(
                newline="", encoding="utf-8-sig"
            ) as handle:
                reference = list(csv.DictReader(handle))
            if [normalize(entity, r)[0] for r in reference] != [
                normalize(entity, r[0])[0] for r in records
            ]:
                raise ValueError("Canonical projection differs from CSV")
            kind = {
                "csv_v1": "csv",
                "json_api_v1": "json_api_pages",
                "jsonl_v1": "jsonl",
            }[entry["format"]]
            report["source_files"][kind] += len(parts)
            if entity in report["rows"]:
                report["rows"][entity] += len(records)
        report["publications"].append(str(folder.relative_to(root)))
    report["integrity"] = "PASS"
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[1]
    )
    parser.add_argument("--include-scenarios", action="store_true")
    parser.add_argument(
        "--report", type=Path, default=Path("build/multiformat_validation.json")
    )
    args = parser.parse_args()
    report = validate(args.root, args.include_scenarios)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
