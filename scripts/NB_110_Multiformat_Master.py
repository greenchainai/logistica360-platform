# CSV + JSON paginado + JSONL: ejecutar en un Lakehouse DEV separado.
CONFIG_PATH = (
    "/lakehouse/default/Files/logistica360/config/config.multiformat.fabric.json"
)
SOURCE_COMMIT_SHA = ""
EXPORT_PATH = ""  # Vacío: histórico configurado; informado: solo esa publicación.

import sys, json
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
from multiformat_engine import multiformat_engine

cfg = json.loads(Path(CONFIG_PATH).read_text(encoding="utf-8"))
if SOURCE_COMMIT_SHA:
    cfg["github_ref"] = SOURCE_COMMIT_SHA
engine = multiformat_engine(cfg, spark)
for export_path in ([EXPORT_PATH] if EXPORT_PATH else cfg["export_paths"]):
    engine.run(export_path, "all")
    print(
        {
            "export": export_path,
            "formats": ["CSV", "JSON", "JSONL"],
            "status": "COMPLETE",
        }
    )
