"""Run the optional mixed-format route on its own SQLite database."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from multiformat_engine import multiformat_engine


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--config", default="config/config.multiformat.local.example.json"
    )
    parser.add_argument("--export-path")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    cfg = json.loads(Path(args.config).read_text())
    for field in ["local_source_root", "sqlite_path", "landing_root"]:
        if not Path(cfg[field]).is_absolute():
            cfg[field] = str((root / cfg[field]).resolve())
    Path(cfg["sqlite_path"]).parent.mkdir(parents=True, exist_ok=True)
    engine = multiformat_engine(cfg)
    try:
        for path in [args.export_path] if args.export_path else cfg["export_paths"]:
            engine.run(path)
            print("Completed mixed:", path)
    finally:
        engine.store.close()


if __name__ == "__main__":
    main()
