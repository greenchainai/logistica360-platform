"""CPU PyTorch lifecycle for the bounded synthetic laboratory.

Training and inference share feature order, preparation and artifact checks.
Current Silver is admissible here ONLY under the generator's stable-attribute
hypothesis. Real sources require feature snapshots available at dispatch.
"""

from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import csv
import hashlib
import json
import math
import platform
import sqlite3

FEATURES = [
    "log_distance",
    "log_weight",
    "log_cost",
    "planned_hours",
    "weekday_sin",
    "weekday_cos",
    "is_express",
]
FEATURE_VERSION = "dispatch_v2"
CUTS = {
    "train": (None, "2026-06-01T00:00:00+00:00", "2026-06-01T00:00:00+00:00"),
    "validation": (
        "2026-06-08T00:00:00+00:00",
        "2026-08-01T00:00:00+00:00",
        "2026-08-01T00:00:00+00:00",
    ),
    "test": (
        "2026-08-08T00:00:00+00:00",
        "2026-10-10T00:00:00+00:00",
        "2026-10-20T00:00:00+00:00",
    ),
}


def sha_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def local_timestamp(text):
    if not text:
        return None
    value = datetime.fromisoformat(str(text))
    # Explicit synthetic convention for repeated autumn hours; real data needs an offset.
    if value.tzinfo is None:
        value = value.replace(tzinfo=ZoneInfo("Europe/Madrid"), fold=0)
    return value.astimezone(timezone.utc)


def prepare_sqlite(database, output, max_rows=50000):
    query = """SELECT s.*,o.order_date,c.service_level
    FROM silver_shipments s JOIN silver_orders o ON o.order_id=s.order_id
    JOIN silver_carriers c ON c.carrier_id=s.carrier_id ORDER BY s.shipment_id"""
    with sqlite3.connect(database) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(query).fetchmany(max_rows + 1)
    if len(rows) > max_rows:
        raise ValueError("ML controller limit exceeded")
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    columns = [
        "shipment_id",
        "order_id",
        "feature_as_of",
        "source_updated_at",
        "split",
        "late_label",
    ] + FEATURES
    populations = {}
    with output.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            dispatch = local_timestamp(row["dispatch_at"])
            plan = local_timestamp(row["planned_delivery_at"])
            actual = local_timestamp(row["actual_delivery_at"])
            version = local_timestamp(row["updated_at"])
            if dispatch is None:
                continue
            numeric = [
                float(row[c]) for c in ["distance_km", "weight_kg", "shipping_cost"]
            ]
            if (
                not all(math.isfinite(x) and x >= 0 for x in numeric)
                or plan is None
                or plan < dispatch
            ):
                raise ValueError("Invalid feature input")
            weekday = datetime.fromisoformat(row["order_date"]).weekday()
            values = [math.log1p(x) for x in numeric] + [
                (plan - dispatch).total_seconds() / 3600,
                math.sin(weekday * 2 * math.pi / 7),
                math.cos(weekday * 2 * math.pi / 7),
                float(row["service_level"] == "EXPRESS"),
            ]
            split = "pending" if actual is None else "excluded"
            label = "" if actual is None else int(actual > plan)
            if actual is not None:
                for name, (start, end, cutoff) in CUTS.items():
                    if (
                        (start is None or dispatch >= datetime.fromisoformat(start))
                        and dispatch < datetime.fromisoformat(end)
                        and max(actual, version) < datetime.fromisoformat(cutoff)
                    ):
                        split = name
            writer.writerow(
                dict(
                    zip(
                        columns,
                        [
                            row["shipment_id"],
                            row["order_id"],
                            dispatch.isoformat(),
                            version.isoformat(),
                            split,
                            label,
                        ]
                        + values,
                    )
                )
            )
            populations[split] = populations.get(split, 0) + 1
    metadata = {
        "feature_version": FEATURE_VERSION,
        "features": FEATURES,
        "cuts_utc": CUTS,
        "rows": populations,
        "features_sha256": sha_file(output),
        "hypotheses": [
            "distance, weight, cost and carrier service stable since dispatch",
            "synthetic label availability represented by max(actual_delivery_at, updated_at)",
            "ambiguous naive autumn timestamp uses fold=0; not a real-source policy",
        ],
        "source_database_sha256": sha_file(database),
    }
    output.with_suffix(".manifest.json").write_text(
        json.dumps(metadata, indent=2), encoding="utf-8"
    )
    return metadata


def make_model(input_size=7):
    import torch
    from torch import nn

    class DelayNet(nn.Module):
        def __init__(self):
            super().__init__()
            self.layers = nn.Sequential(
                nn.Linear(input_size, 16),
                nn.ReLU(),
                nn.Linear(16, 8),
                nn.ReLU(),
                nn.Linear(8, 1),
            )

        def forward(self, x):
            return self.layers(x).view(-1)

    return DelayNet()


def evaluate(labels, probability, threshold):
    import numpy as np
    from sklearn.metrics import (
        roc_auc_score,
        average_precision_score,
        brier_score_loss,
        confusion_matrix,
        precision_score,
        recall_score,
    )

    alert = probability >= threshold
    return {
        "rows": len(labels),
        "late": int(labels.sum()),
        "roc_auc": float(roc_auc_score(labels, probability)),
        "average_precision": float(average_precision_score(labels, probability)),
        "brier": float(brier_score_loss(labels, probability)),
        "precision": float(precision_score(labels, alert, zero_division=0)),
        "recall": float(recall_score(labels, alert, zero_division=0)),
        "confusion_matrix": confusion_matrix(labels, alert, labels=[0, 1]).tolist(),
        "threshold": float(threshold),
        "decision_cost": int(
            3 * np.sum((labels == 1) & ~alert) + np.sum((labels == 0) & alert)
        ),
    }


def train(features_csv, output_dir, epochs=80, seed=3602026, max_rows=50000):
    import copy
    import importlib.metadata
    import random
    import numpy as np
    import pandas as pd
    import torch
    from torch import nn
    from torch.utils.data import DataLoader, TensorDataset
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    from sklearn.pipeline import make_pipeline

    if not 1 <= epochs <= 1000:
        raise ValueError("epochs must be between 1 and 1000")
    rows = pd.read_csv(features_csv, nrows=max_rows + 1)
    if len(rows) > max_rows or rows["shipment_id"].duplicated().any():
        raise ValueError("Oversized or duplicated ML population")
    meta_path = Path(features_csv).with_suffix(".manifest.json")
    prepared = json.loads(meta_path.read_text())
    if (
        sha_file(features_csv) != prepared["features_sha256"]
        or prepared["features"] != FEATURES
        or prepared.get("feature_version") != FEATURE_VERSION
    ):
        raise ValueError("Prepared dataset integrity or feature contract mismatch")
    sets = {name: rows[rows["split"] == name] for name in CUTS}
    for name, data in sets.items():
        if data.empty or set(data.late_label.unique()) != {0, 1}:
            raise ValueError("Both label classes required in " + name)
    for a, b in [("train", "validation"), ("train", "test"), ("validation", "test")]:
        if set(sets[a].order_id) & set(sets[b].order_id):
            raise ValueError("Order leakage across temporal sets")
    arrays = {
        name: (
            data[FEATURES].to_numpy(dtype="float32"),
            data.late_label.to_numpy(dtype="float32"),
        )
        for name, data in sets.items()
    }
    if not all(np.isfinite(x).all() for x, y in arrays.values()):
        raise ValueError("Non-finite features")
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    torch.set_num_threads(2)
    torch.use_deterministic_algorithms(True)
    mean = arrays["train"][0].mean(axis=0)
    std = arrays["train"][0].std(axis=0)
    std = np.where(std < 1e-6, 1, std)
    tensors = {
        k: (torch.tensor(((x - mean) / std).astype("float32")), torch.tensor(y))
        for k, (x, y) in arrays.items()
    }
    model = make_model()
    loss_fn = nn.BCEWithLogitsLoss()
    optimizer = torch.optim.Adam(model.parameters(), lr=0.001)
    loader = DataLoader(
        TensorDataset(*tensors["train"]),
        batch_size=256,
        shuffle=True,
        generator=torch.Generator().manual_seed(seed),
    )
    history = []
    best_loss = float("inf")
    best = None
    wait = 0
    best_epoch = None
    for epoch in range(1, epochs + 1):
        model.train()
        total = 0
        for x, y in loader:
            optimizer.zero_grad()
            loss = loss_fn(model(x), y)
            loss.backward()
            optimizer.step()
            total += float(loss.detach()) * len(y)
        model.eval()
        with torch.no_grad():
            val = float(
                loss_fn(model(tensors["validation"][0]), tensors["validation"][1])
            )
        if not math.isfinite(val):
            raise ValueError("Non-finite validation loss")
        history.append(
            {
                "epoch": epoch,
                "train_loss": total / len(sets["train"]),
                "validation_loss": val,
            }
        )
        if val < best_loss - 1e-4:
            best_loss = val
            best = copy.deepcopy(model.state_dict())
            best_epoch = epoch
            wait = 0
        else:
            wait += 1
        if wait >= 8:
            break
    model.load_state_dict(best)
    model.eval()

    def probability(x):
        with torch.no_grad():
            return torch.sigmoid(model(x)).numpy()

    thresholds = np.arange(0.10, 0.81, 0.01)
    val_probability = probability(tensors["validation"][0])
    yval = arrays["validation"][1]
    costs = [
        3 * np.sum((yval == 1) & (val_probability < t))
        + np.sum((yval == 0) & (val_probability >= t))
        for t in thresholds
    ]
    threshold = float(thresholds[int(np.argmin(costs))])
    # Test is read only after model and threshold selection.
    test_probability = probability(tensors["test"][0])
    metrics = evaluate(arrays["test"][1], test_probability, threshold)
    baseline = make_pipeline(
        StandardScaler(), LogisticRegression(max_iter=1000, random_state=seed)
    )
    baseline.fit(*arrays["train"])
    base_val = baseline.predict_proba(arrays["validation"][0])[:, 1]
    base_costs = [
        3 * np.sum((yval == 1) & (base_val < t)) + np.sum((yval == 0) & (base_val >= t))
        for t in thresholds
    ]
    base_t = float(thresholds[int(np.argmin(base_costs))])
    baseline_metrics = evaluate(
        arrays["test"][1], baseline.predict_proba(arrays["test"][0])[:, 1], base_t
    )
    output = Path(output_dir)
    if output.exists():
        raise FileExistsError("Use a new model directory; candidates are immutable")
    output.mkdir(parents=True)
    weights = output / "weights.pt"
    torch.save(model.state_dict(), weights)
    restored = make_model()
    restored.load_state_dict(torch.load(weights, map_location="cpu", weights_only=True))
    restored.eval()
    with torch.no_grad():
        np.testing.assert_allclose(
            torch.sigmoid(restored(tensors["test"][0])).numpy(),
            test_probability,
            rtol=1e-6,
            atol=1e-7,
        )
    manifest = {
        "model_version": "delay_" + sha_file(weights)[:16],
        "architecture": [7, 16, 8, 1],
        "parameters": sum(p.numel() for p in model.parameters()),
        "features": FEATURES,
        "feature_version": FEATURE_VERSION,
        "mean": mean.tolist(),
        "std": std.tolist(),
        "threshold": threshold,
        "best_epoch": best_epoch,
        "seed": seed,
        "max_epochs": epochs,
        "dataset": prepared,
        "metrics": metrics,
        "baseline": baseline_metrics,
        "weights_sha256": sha_file(weights),
        "approval_required": True,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "versions": {
            n: importlib.metadata.version(n)
            for n in ["torch", "numpy", "pandas", "scikit-learn"]
        },
        "python": platform.python_version(),
        "device": "cpu",
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    (output / "history.json").write_text(
        json.dumps(history, indent=2), encoding="utf-8"
    )
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(7, 4))
    ax.plot(
        [h["epoch"] for h in history],
        [h["train_loss"] for h in history],
        label="Entrenamiento",
    )
    ax.plot(
        [h["epoch"] for h in history],
        [h["validation_loss"] for h in history],
        label="Validación",
    )
    ax.axvline(best_epoch, color="black", linestyle="--", linewidth=1)
    ax.set(xlabel="Época", ylabel="Pérdida binaria")
    ax.legend()
    fig.tight_layout()
    fig.savefig(output / "learning_curve.png", dpi=300)
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(5, 4))
    matrix = np.array(metrics["confusion_matrix"])
    ax.imshow(matrix, cmap="Greys")
    for (i, j), v in np.ndenumerate(matrix):
        ax.text(
            j,
            i,
            str(v),
            ha="center",
            va="center",
            color="white" if v > matrix.max() / 2 else "black",
        )
    ax.set(
        xticks=[0, 1],
        yticks=[0, 1],
        xticklabels=["Puntual", "Retraso"],
        yticklabels=["Puntual", "Retraso"],
        xlabel="Predicción",
        ylabel="Resultado observado",
    )
    fig.tight_layout()
    fig.savefig(output / "confusion_matrix.png", dpi=300)
    plt.close(fig)
    return manifest


def approve(model_dir, expected_weights_sha256, reason):
    directory = Path(model_dir)
    manifest = json.loads((directory / "manifest.json").read_text())
    if (
        not reason.strip()
        or sha_file(directory / "weights.pt") != expected_weights_sha256
        or expected_weights_sha256 != manifest["weights_sha256"]
    ):
        raise ValueError("Reason and exact verified weights hash required")
    approval = {
        "model_version": manifest["model_version"],
        "weights_sha256": expected_weights_sha256,
        "manifest_sha256": sha_file(directory / "manifest.json"),
        "reason": reason,
        "approved_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    path = directory / "approval.json"
    with path.open("x", encoding="utf-8") as f:
        json.dump(approval, f, indent=2)
    return approval


def prediction_rows(features_csv, model_dir, max_rows=50000):
    import numpy as np
    import pandas as pd
    import torch
    from logistica360 import digest

    root = Path(model_dir)
    manifest = json.loads((root / "manifest.json").read_text())
    approval = json.loads((root / "approval.json").read_text())
    if (
        sha_file(root / "manifest.json") != approval["manifest_sha256"]
        or sha_file(root / "weights.pt") != manifest["weights_sha256"]
        or approval["weights_sha256"] != manifest["weights_sha256"]
    ):
        raise ValueError("Unapproved or corrupted model")
    if (
        manifest["features"] != FEATURES
        or manifest["feature_version"] != FEATURE_VERSION
        or manifest["architecture"] != [7, 16, 8, 1]
    ):
        raise ValueError("Incompatible feature/model contract")
    prepared = json.loads(Path(features_csv).with_suffix(".manifest.json").read_text())
    if (
        sha_file(features_csv) != prepared["features_sha256"]
        or prepared["features"] != FEATURES
        or prepared.get("feature_version") != FEATURE_VERSION
    ):
        raise ValueError("Prepared dataset integrity failed")
    data = pd.read_csv(features_csv, nrows=max_rows + 1)
    if len(data) > max_rows:
        raise ValueError("ML controller limit exceeded")
    data = data[data["split"] == "pending"]
    if data.shipment_id.duplicated().any():
        raise ValueError("Duplicate scoring key")
    values = data[FEATURES].to_numpy(dtype="float32")
    mean = np.array(manifest["mean"], dtype="float32")
    std = np.array(manifest["std"], dtype="float32")
    if (
        len(mean) != 7
        or len(std) != 7
        or not np.isfinite(mean).all()
        or not np.isfinite(std).all()
        or not (std > 0).all()
        or not np.isfinite(values).all()
    ):
        raise ValueError("Invalid preparation or feature values")
    model = make_model()
    model.load_state_dict(
        torch.load(root / "weights.pt", map_location="cpu", weights_only=True)
    )
    model.eval()
    with torch.no_grad():
        prob = torch.sigmoid(model(torch.tensor((values - mean) / std))).numpy()
    if not np.isfinite(prob).all() or not ((prob >= 0) & (prob <= 1)).all():
        raise ValueError("Invalid probabilities")
    stamp = datetime.now(timezone.utc).isoformat()
    run_id = hashlib.sha256(stamp.encode()).hexdigest()
    rows = []
    for record, p in zip(data.itertuples(index=False), prob):
        identity = [
            record.shipment_id,
            manifest["model_version"],
            record.feature_as_of,
            FEATURE_VERSION,
        ]
        row = dict(
            prediction_id=digest(identity),
            shipment_id=record.shipment_id,
            model_version=manifest["model_version"],
            feature_as_of=record.feature_as_of,
            feature_version=FEATURE_VERSION,
            late_probability=float(p),
            decision_threshold=manifest["threshold"],
            is_high_risk=bool(p >= manifest["threshold"]),
            scored_at=stamp,
            run_id=run_id,
        )
        row["_content_hash"] = digest(
            {k: v for k, v in row.items() if k not in ["scored_at", "run_id"]}
        )
        rows.append(row)
    return rows


def score(features_csv, model_dir, database, max_rows=50000):
    from types import SimpleNamespace
    from logistica360 import SQLiteStore, Engine, initialize_control

    store = SQLiteStore(str(database), limit=max_rows)
    initialize_control(store)
    context = SimpleNamespace(
        store=store,
        cfg={"environment": "dev", "code_version": "2.0.0"},
        run_id=hashlib.sha256(
            datetime.now(timezone.utc).isoformat().encode()
        ).hexdigest(),
        source=SimpleNamespace(revision=sha_file(features_csv)),
    )

    def work():
        rows = prediction_rows(features_csv, model_dir, max_rows)
        if not rows:
            store.db.execute(
                "CREATE TABLE IF NOT EXISTS gold_shipment_predictions (prediction_id TEXT PRIMARY KEY, shipment_id TEXT, model_version TEXT, feature_as_of TEXT, feature_version TEXT, late_probability REAL, decision_threshold REAL, is_high_risk INTEGER, scored_at TEXT, run_id TEXT, _content_hash TEXT)"
            )
            store.db.commit()
        metrics = store.merge("gold.shipment_predictions", rows, ["prediction_id"])
        return dict(
            rows_received=len(rows),
            rows_valid=len(rows),
            rows_rejected=0,
            rows_deduplicated=0,
            rows_written=metrics["rows_inserted"] + metrics["rows_updated"],
            rows_target_total=store.count("gold.shipment_predictions"),
            **metrics
        )

    try:
        result = Engine.audit(
            context,
            "ml",
            "shipment_predictions",
            context.source.revision,
            str(features_csv),
            work,
        )
        result["rows_scored"] = result["rows_received"]
        return result
    finally:
        store.close()
