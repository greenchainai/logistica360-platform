# Registrar una decisión explícita ligada al hash después de revisar métricas y contexto.
MODEL_DIR = "/lakehouse/default/Files/logistica360/models/candidate_001"
EXPECTED_WEIGHTS_SHA256 = ""
REASON = ""

import sys
from pathlib import Path

LIB_DIR = "/lakehouse/default/Files/logistica360/lib"
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)
from ml_pipeline import approve

print(approve(MODEL_DIR, EXPECTED_WEIGHTS_SHA256, REASON))
