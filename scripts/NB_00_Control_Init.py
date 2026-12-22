# Crea esquemas y tablas de control con IF NOT EXISTS; no borra datos.
# Parámetros: configurar antes de ejecutar.
CONFIG_PATH = "/lakehouse/default/Files/logistica360/config/config.fabric.json"
EXPORT_PATH = "data/raw/initial"

import sys, json
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
from logistica360 import Engine, DeltaStore, initialize_control

cfg = json.loads(Path(CONFIG_PATH).read_text(encoding="utf-8"))
initialize_control(DeltaStore(spark, cfg.get("max_driver_rows", 50000)))
print("Tablas de control disponibles; datos existentes conservados.")
