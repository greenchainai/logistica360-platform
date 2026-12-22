"""Train a CPU candidate; never promote automatically."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from ml_pipeline import train


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--features", default="build/features.csv")
    p.add_argument("--output", required=True)
    p.add_argument("--epochs", type=int, default=80)
    a = p.parse_args()
    m = train(a.features, a.output, a.epochs)
    print(
        json.dumps(
            {
                "model_version": m["model_version"],
                "metrics": m["metrics"],
                "weights_sha256": m["weights_sha256"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
