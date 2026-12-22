"""Record an explicit, hash-bound lab approval after reviewing metrics."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from ml_pipeline import approve


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model-dir", required=True)
    p.add_argument("--weights-sha256", required=True)
    p.add_argument("--reason", required=True)
    a = p.parse_args()
    print(json.dumps(approve(a.model_dir, a.weights_sha256, a.reason), indent=2))


if __name__ == "__main__":
    main()
