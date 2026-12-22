# Normaliza order_lines, valida, envía rechazos a cuarentena y aplica MERGE incremental.
# Parámetros: configurar antes de ejecutar.
CONFIG_PATH = "/lakehouse/default/Files/logistica360/config/config.fabric.json"
EXPORT_PATH = "data/raw/initial"

SOURCE_COMMIT_SHA = ""  # Optional fixed data commit from the parent pipeline

import sys, json
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
from logistica360 import Engine, DeltaStore, initialize_control

cfg = json.loads(Path(CONFIG_PATH).read_text(encoding="utf-8"))
if SOURCE_COMMIT_SHA:
    cfg["github_ref"] = SOURCE_COMMIT_SHA
engine = Engine(cfg, spark)
engine.run(EXPORT_PATH, "silver", "order_lines")
