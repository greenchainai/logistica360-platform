# Puntuar pendientes con versión aprobada y aplicar MERGE Gold; ejecutar después de preparar las variables del corte.
CONFIG_PATH = "/lakehouse/default/Files/logistica360/config/config.fabric.json"
BATCH_ID = ""
FEATURES_PATH = "/lakehouse/default/Files/logistica360/ml/features.csv"
MODEL_DIR = "/lakehouse/default/Files/logistica360/models/candidate_001"

import sys, json
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
cfg = json.loads(Path(CONFIG_PATH).read_text(encoding="utf-8"))
if cfg.get("manifest_name") == "manifest.multiformat.json":
    from multiformat_engine import effective_config

    cfg = effective_config(cfg)
from ml_fabric import require_gold_cut, predict_fabric

require_gold_cut(spark, BATCH_ID, cfg)
print(
    predict_fabric(
        spark,
        FEATURES_PATH,
        MODEL_DIR,
        cfg.get("max_ml_rows", 50000),
        batch_id=BATCH_ID,
        cfg=cfg,
    )
)
