# Entrenar en CPU, comparar baseline y guardar una candidata; no promueve modelos.
CONFIG_PATH = "/lakehouse/default/Files/logistica360/config/config.fabric.json"
FEATURES_PATH = "/lakehouse/default/Files/logistica360/ml/features.csv"
MODEL_DIR = "/lakehouse/default/Files/logistica360/models/candidate_001"

import sys, json
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
cfg = json.loads(Path(CONFIG_PATH).read_text(encoding="utf-8"))
from ml_pipeline import train

result = train(FEATURES_PATH, MODEL_DIR, max_rows=cfg.get("max_ml_rows", 50000))
print(
    {
        "model_version": result["model_version"],
        "metrics": result["metrics"],
        "weights_sha256": result["weights_sha256"],
    }
)
