"""Score pending dispatched shipments and upsert the local Gold result."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from ml_pipeline import score


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model-dir", required=True)
    p.add_argument("--features", default="build/features.csv")
    p.add_argument("--database", default="build/logistica360_v2.db")
    a = p.parse_args()
    print(json.dumps(score(a.features, a.model_dir, a.database), indent=2))


if __name__ == "__main__":
    main()
