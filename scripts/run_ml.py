"""Prepare and train a candidate. Approval and inference are separate commands."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from ml_pipeline import prepare_sqlite, train


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--database", default="build/logistica360_v2.db")
    p.add_argument("--features", default="build/features.csv")
    p.add_argument("--output", required=True)
    p.add_argument("--epochs", type=int, default=80)
    a = p.parse_args()
    prepare_sqlite(a.database, a.features)
    result = train(a.features, a.output, a.epochs)
    print(json.dumps(result["metrics"], indent=2))


if __name__ == "__main__":
    main()
