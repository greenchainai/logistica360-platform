"""Package the versioned source and reference artifacts, excluding local outputs."""

import argparse, hashlib, json
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    root = Path(__file__).resolve().parents[1]
    excluded = {
        "build",
        "__pycache__",
        ".pytest_cache",
        ".git",
        ".venv",
        "simulation_landing",
    }
    files = [
        f
        for f in root.rglob("*")
        if f.is_file()
        and not excluded.intersection(f.relative_to(root).parts)
        and f.suffix not in {".pyc", ".db"}
        and f.name not in {"config.fabric.json", "PACKAGE_MANIFEST.json"}
        and "secret" not in f.name.lower()
    ]
    a.output.parent.mkdir(parents=True, exist_ok=True)
    files = [f for f in files if f.resolve() != a.output.resolve()]
    manifest = {
        "version": (root / "VERSION").read_text().strip(),
        "hash": "sha256",
        "note": "Integrity inventory, not a cryptographic signature. Excludes this manifest itself.",
        "files": {
            f.relative_to(root).as_posix(): {
                "sha256": hashlib.sha256(f.read_bytes()).hexdigest(),
                "bytes": f.stat().st_size,
            }
            for f in sorted(files)
        },
    }
    with ZipFile(a.output, "w", ZIP_DEFLATED) as z:
        for f in sorted(files):
            z.write(f, Path("LOGISTICA360_PLATFORM") / f.relative_to(root))
        z.writestr(
            "LOGISTICA360_PLATFORM/PACKAGE_MANIFEST.json",
            json.dumps(manifest, indent=2),
        )
    print(f"{len(files)} source/artifact files packaged")


if __name__ == "__main__":
    main()
