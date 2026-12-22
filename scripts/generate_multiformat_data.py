"""Add JSON/API and JSONL equivalents beside CSV; never overwrite existing files."""

import argparse, csv, hashlib, json, sys, math
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from source_formats import object_from_row, FORMATS


def generate_publication(folder, page_size=3000):
    folder = Path(folder)
    if page_size < 1:
        raise ValueError("Positive page size required")
    source = json.loads((folder / "manifest.json").read_text())
    target = {
        "schema_version": "multiformat.v1",
        **{k: source[k] for k in ["mode", "timezone", "export_completed_at"]},
        "files": [],
    }
    outputs = {}

    def part(name, raw, rows):
        outputs[name] = raw
        return {"file": name, "rows": rows, "sha256": hashlib.sha256(raw).hexdigest()}

    for entry in source["files"]:
        entity = entry["file"].removesuffix(".csv")
        if entity not in ["shipments", "incidents"]:
            parts = [dict(entry)]
        else:
            with (folder / entry["file"]).open(
                newline="", encoding="utf-8-sig"
            ) as handle:
                rows = list(csv.DictReader(handle))
            if entity == "shipments":
                pages = max(1, math.ceil(len(rows) / page_size))
                if pages > 1024:
                    raise ValueError("Publication exceeds the 1024-page contract")
                parts = []
                for i in range(pages):
                    selected = rows[i * page_size : (i + 1) * page_size]
                    name = f"shipments.page_{i+1:03d}.json"
                    page = {
                        "schema_version": "shipment.api.v1",
                        "entity": "shipments",
                        "pagination": {
                            "page": i + 1,
                            "total_pages": pages,
                            "total_records": len(rows),
                            "next_file": (
                                f"shipments.page_{i+2:03d}.json"
                                if i + 1 < pages
                                else None
                            ),
                        },
                        "data": [object_from_row(entity, r) for r in selected],
                    }
                    raw = (
                        json.dumps(page, ensure_ascii=False, indent=2, allow_nan=False)
                        + "\n"
                    ).encode()
                    parts.append(part(name, raw, len(selected)))
            else:
                raw = "".join(
                    json.dumps(
                        object_from_row(entity, r), ensure_ascii=False, allow_nan=False
                    )
                    + "\n"
                    for r in rows
                ).encode()
                parts = [part("incidents.events.jsonl", raw, len(rows))]
        target["files"].append(
            {
                "entity": entity,
                "format": FORMATS[entity],
                "file": parts[0]["file"],
                "rows": entry["rows"],
                "parts": parts,
            }
        )
    outputs["manifest.multiformat.json"] = (
        json.dumps(target, ensure_ascii=False, indent=2) + "\n"
    ).encode()
    # Preflight all collisions before writing; byte-identical regeneration is accepted.
    for name, data in outputs.items():
        path = folder / name
        if path.exists() and path.read_bytes() != data:
            raise ValueError("Existing publication differs: " + str(path))
    for name, data in outputs.items():
        (folder / name).write_bytes(data)
    return {
        "path": str(folder),
        "files": len(outputs),
        "shipments": next(
            e["rows"] for e in target["files"] if e["entity"] == "shipments"
        ),
        "incidents": next(
            e["rows"] for e in target["files"] if e["entity"] == "incidents"
        ),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[1]
    )
    parser.add_argument("--page-size", type=int, default=3000)
    args = parser.parse_args()
    folders = (
        [args.root / "data/raw/initial"]
        + sorted((args.root / "data/raw/daily").glob("*/export_*"))
        + sorted((args.root / "data/raw/scenarios").glob("*/export_*"))
    )
    print(
        json.dumps([generate_publication(f, args.page_size) for f in folders], indent=2)
    )


if __name__ == "__main__":
    main()
