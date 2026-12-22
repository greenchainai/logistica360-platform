"""Run from package root; SQLite simulation only."""

import sys, json, argparse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from logistica360 import Engine


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/config.local.example.json")
    parser.add_argument(
        "--layer", choices=["all", "bronze", "silver", "gold"], default="all"
    )
    parser.add_argument("--entity", default=None)
    parser.add_argument("--export-path", default=None)
    a = parser.parse_args()
    cfg = json.loads(Path(a.config).read_text())
    root = Path(__file__).resolve().parents[1]
    for field in ["local_source_root", "sqlite_path", "landing_root"]:
        if not Path(cfg[field]).is_absolute():
            cfg[field] = str((root / cfg[field]).resolve())
    Path(cfg["sqlite_path"]).parent.mkdir(parents=True, exist_ok=True)
    e = Engine(cfg)
    try:
        for path in ([a.export_path] if a.export_path else cfg["export_paths"]):
            e.run(path, a.layer, a.entity)
            print("Completed:", path, a.layer, a.entity or "*")
    finally:
        e.store.close()


if __name__ == "__main__":
    main()
