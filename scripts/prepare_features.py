"""Prepare bounded local features after run_local.py."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from ml_pipeline import prepare_sqlite


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--database", default="build/logistica360_v2.db")
    p.add_argument("--output", default="build/features.csv")
    a = p.parse_args()
    print(json.dumps(prepare_sqlite(a.database, a.output), indent=2))


if __name__ == "__main__":
    main()
