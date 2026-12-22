# Preparar variables distribuidas y transferir una muestra acotada al controlador.
CONFIG_PATH = "/lakehouse/default/Files/logistica360/config/config.fabric.json"
BATCH_ID = ""  # Obligatorio: corte confirmado por los siete Gold
FEATURES_PATH = "/lakehouse/default/Files/logistica360/ml/features.csv"

import sys, json
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
cfg = json.loads(Path(CONFIG_PATH).read_text(encoding="utf-8"))
if cfg.get("manifest_name") == "manifest.multiformat.json":
    from multiformat_engine import effective_config

    cfg = effective_config(cfg)
from ml_fabric import require_gold_cut, prepare_fabric

require_gold_cut(spark, BATCH_ID, cfg)
print(
    prepare_fabric(
        spark, FEATURES_PATH, cfg.get("max_ml_rows", 50000), batch_id=BATCH_ID, cfg=cfg
    )
)
