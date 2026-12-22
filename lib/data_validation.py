"""Read-only validation of all six CSV per publication; no silent repairs."""

from pathlib import Path
from datetime import datetime
import csv
import hashlib
import io
import json
from logistica360 import (
    ENTITIES,
    EXPECTED,
    KEYS,
    PARENTS,
    normalize,
    key,
    content_digest,
)


def validate_raw(root, include_scenarios=False):
    root = Path(root)
    folders = [root / "data/raw/initial"] + sorted(
        (root / "data/raw/daily").glob("*/export_*")
    )
    if include_scenarios:
        folders += sorted((root / "data/raw/scenarios").glob("*/export_*"))
    state = {e: {} for e in ENTITIES}
    report = {
        "publications": [],
        "csv_files": 0,
        "raw_rejected": 0,
        "exact_duplicates": 0,
        "errors": [],
    }
    for folder in folders:
        m = json.loads((folder / "manifest.json").read_text())
        cut = datetime.fromisoformat(m["export_completed_at"])
        if (
            m["mode"] not in ["initial_snapshot", "delta_upsert"]
            or m["timezone"] != "Europe/Madrid"
        ):
            raise ValueError("Manifest contract mismatch")
        entries = {x["file"]: x for x in m["files"]}
        if (
            len(entries) != 6
            or len(m["files"]) != 6
            or set(entries) != {e + ".csv" for e in ENTITIES}
        ):
            raise ValueError("Six unique files required")
        counts = {}
        for entity in ENTITIES:
            entry = entries[entity + ".csv"]
            raw = (folder / entry["file"]).read_bytes()
            if (
                type(entry["rows"]) is not int
                or entry["rows"] < 0
                or hashlib.sha256(raw).hexdigest() != entry["sha256"]
            ):
                raise ValueError("Hash/count contract mismatch")
            reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
            if reader.fieldnames != EXPECTED[entity]:
                raise ValueError("Header mismatch")
            count = 0
            seen = set()
            for count, rawrow in enumerate(reader, 1):
                if None in rawrow or any(v is None for v in rawrow.values()):
                    raise ValueError("Malformed CSV")
                row, errors = normalize(entity, rawrow)
                for fk, parent, pk in PARENTS.get(entity, []):
                    if (row.get(fk),) not in state[parent]:
                        errors.append("FK_NOT_FOUND:" + fk)
                for c in [
                    "created_at",
                    "updated_at",
                    "dispatch_at",
                    "actual_delivery_at",
                    "incident_at",
                    "resolved_at",
                ]:
                    if row.get(c) and datetime.fromisoformat(row[c]) > cut:
                        errors.append("FUTURE_AT_CUT:" + c)
                if errors:
                    report["raw_rejected"] += 1
                    report["errors"].append(
                        {
                            "file": str((folder / entry["file"]).relative_to(root)),
                            "record": count,
                            "key": key(row, KEYS[entity]),
                            "rules": sorted(set(errors)),
                        }
                    )
                    continue
                identity = (
                    key(row, KEYS[entity]),
                    row["updated_at"],
                    content_digest(row),
                )
                if identity in seen:
                    report["exact_duplicates"] += 1
                seen.add(identity)
                old = state[entity].get(key(row, KEYS[entity]))
                if (
                    old
                    and row["updated_at"] == old["updated_at"]
                    and content_digest(row) != content_digest(old)
                ):
                    raise ValueError("Equal-version conflict")
                if old is None or row["updated_at"] > old["updated_at"]:
                    state[entity][key(row, KEYS[entity])] = row
            if count != entry["rows"]:
                raise ValueError("Manifest row mismatch")
            counts[entity] = count
            report["csv_files"] += 1
        report["publications"].append(
            {"path": str(folder.relative_to(root)), "counts": counts}
        )
    report["final_keys"] = {e: len(state[e]) for e in ENTITIES}
    report["integrity"] = "PASS"
    report["quality"] = (
        "EXPECTED_ANOMALIES"
        if report["raw_rejected"] == 1 and report["exact_duplicates"] == 1
        else "REVIEW"
    )
    return report
