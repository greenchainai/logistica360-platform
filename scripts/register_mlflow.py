"""Optional MLflow candidate experiment; never changes production model aliases."""

import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from ml_pipeline import sha_file


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model-dir", type=Path, required=True)
    p.add_argument("--tracking-uri", required=True)
    p.add_argument("--experiment", default="LOGISTICA360_delay")
    a = p.parse_args()
    m = json.loads((a.model_dir / "manifest.json").read_text())
    if sha_file(a.model_dir / "weights.pt") != m["weights_sha256"]:
        raise ValueError("Weights integrity failed")
    import mlflow

    mlflow.set_tracking_uri(a.tracking_uri)
    mlflow.set_experiment(a.experiment)
    with mlflow.start_run(run_name=m["model_version"]) as run:
        mlflow.log_params(
            {
                k: m[k]
                for k in [
                    "model_version",
                    "seed",
                    "best_epoch",
                    "threshold",
                    "feature_version",
                ]
            }
        )
        mlflow.log_metrics(
            {
                k: float(v)
                for k, v in m["metrics"].items()
                if isinstance(v, (int, float))
            }
        )
        mlflow.log_artifacts(str(a.model_dir), artifact_path="candidate")
        mlflow.set_tag("approval_state", "candidate")
        print(json.dumps({"run_id": run.info.run_id, "state": "candidate"}))


if __name__ == "__main__":
    main()
