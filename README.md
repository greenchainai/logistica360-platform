# LOGISTICA360 PLATFORM · 2.1.0

Proyecto ficticio de «Del dato a la inteligencia». Se conserva el raw_v2 original: seis entidades, histórico y diez deltas, con un duplicado exacto y una cantidad negativa deliberados. Esta entrega añade PyTorch ejecutable, procesamiento distribuido en Fabric y documentación para desarrollar con asistencia de IA.

## Nuevo: ejemplos JSON y JSONL

La versión 2.1 añade una ruta alternativa: **cuatro entidades CSV, expediciones JSON paginadas e incidencias JSONL**. Conserva las seis entidades, los CSV y los MERGE existentes. Empieza por [el ejemplo pequeño y la guía de formatos](docs/JSON_AND_JSONL.md).

```bash
python scripts/run_multiformat.py --config config/config.multiformat.small.local.json
```

El recorrido completo usa `python scripts/run_multiformat.py` y una base distinta de la ruta CSV. En Fabric utiliza `NB_110_Multiformat_Master` y un Lakehouse separado. Consulta [las nuevas evidencias](docs/VALIDATION_MULTIFORMAT.md).

## Empieza aquí

| Necesidad | Entrada |
|---|---|
| Entender el diseño | [Arquitectura](docs/ARCHITECTURE.md) |
| Ver qué se corrigió | [Revisión](docs/REVIEW.md) y [CHANGELOG](CHANGELOG.md) |
| Reproducir entrenamiento e inferencia | [PyTorch](docs/PYTORCH.md) |
| Ejecutar PySpark | [Fabric](docs/FABRIC.md) |
| Revisar datos | `python scripts/validate_raw.py` |
| Mejorar rendimiento con evidencia | [Performance](docs/PERFORMANCE.md) |
| Usar un asistente de programación | [Guía de prompts](docs/prompts/00_MASTER.md) y [AGENTS.md](AGENTS.md) |
| Consultar lo que se probó | [Evidencias](docs/VALIDATION.md) |

## Laboratorio local · Python 3.11 o 3.12

Desde esta carpeta, sin instalar dependencias para ETL:

```bash
python scripts/validate_raw.py
python scripts/run_local.py
python -m unittest discover -s tests -p test_pipeline.py -v
```

La referencia usa SQLite, no simula un clúster ni acredita los permisos de Fabric. `build/` contiene salidas regenerables. Los tests crean su propia base temporal: no requieren ejecutar primero `run_local.py`.

## Los scripts PyTorch que faltaban

```bash
python -m pip install -r requirements-ml.txt
python -m pip install torch==2.9.1 --index-url https://download.pytorch.org/whl/cpu
# Opcional: habilitar pendientes despachadas para la demostración de inferencia.
python scripts/run_local.py --export-path data/raw/scenarios/dispatch_2026-10-21/export_001
python scripts/run_ml.py --output build/model_candidate_001
```

Revisa `build/model_candidate_001/manifest.json`, las métricas y las dos gráficas. El entrenamiento NO aprueba el modelo automáticamente. Después registra una decisión y puntúa:

```bash
python scripts/approve_model.py --model-dir build/model_candidate_001 --weights-sha256 HASH_MOSTRADO_POR_EL_ENTRENAMIENTO --reason "Aceptación del laboratorio sintético en DEV"
python scripts/predict_pytorch.py --model-dir build/model_candidate_001
python -m unittest discover -s tests -p test_ml.py -v
```

Sustituye el marcador HASH por el SHA-256 real de `weights.pt`. No es una credencial. La inferencia hace upsert en `gold_shipment_predictions` de SQLite; su repetición conserva claves y contenido. Los equivalentes Fabric están en `NB_400_ML_Prepare`, `NB_410_ML_Train`, `NB_420_ML_Approve` y `NB_430_ML_Predict`, en `scripts/` y `notebooks/`.

El histórico original termina con 732 pendientes sin salida registrada: en ese corte la inferencia devuelve cero elegibles, correctamente. El escenario opcional conserva los 66 CSV y añade seis archivos en otra carpeta, con 732 transiciones sintéticas al despacho. Lee [el contrato del escenario](docs/ML_DISPATCH_SCENARIO.md).

## Fabric y migración

**Usa un Lakehouse DEV nuevo para v2; usa otro distinto para la ruta mixta.** Cambian Bronze, hashes, tipos, watermarks y métricas. No reemplaces únicamente una biblioteca en la instalación v1. Sigue [MIGRATION.md](docs/MIGRATION.md).

Sube **todos** los módulos de `lib/`, adjunta el Lakehouse con esquemas, prepara el Environment y completa la configuración sin secretos. `Engine(cfg, spark)` selecciona el motor nativo distribuido. HTTP, manifiestos y comprobación de bytes siguen acotados en el driver; las entidades Bronze/Silver/Gold permanecen en DataFrames. El pequeño conjunto ML tiene un límite propio.

`SOURCE_COMMIT_SHA` permite fijar el mismo commit de datos entre notebooks de capas. `NB_999_Master_All` usa una instancia que fija la revisión una sola vez. La integración Git de Fabric sincroniza definiciones; la API GitHub lee los archivos de datos del perfil elegido. Son recorridos separados.

## Garantías y límites

- MERGE compara contenido sin `updated_at`; una versión posterior idéntica avanza metadata y se cuenta dentro de `rows_unchanged`. Una versión antigua se registra como `rows_stale`.
- No hay bajas por ausencia. Los CSV diarios son upserts; `is_active=False` es una baja lógica.
- Un escritor por tabla. `single_writer_ack=true` declara que has configurado esa política; no es un bloqueo distribuido.
- Delta confirma cada tabla. Auditoría, checkpoints y las siete salidas Gold no forman una transacción global. Un timeout posterior al commit exige reconciliación.
- Silver clasifica versiones y contenido; Gold procesa claves afectadas mediante planes persistidos antes del MERGE de Silver. La primera carga y el calendario se evalúan completos. Consulta [INCREMENTAL_MERGE.md](docs/INCREMENTAL_MERGE.md).
- El modelo usa datos sintéticos y una hipótesis explícita de atributos estables al despacho. No demuestra rendimiento comercial.
- La referencia de ML guardada en `artifacts/reference_model/` es una candidata local real de esta revisión. No incluye una aprobación productiva.
- DEV/PRE/PRO, Key Vault, GitHub autenticado y publicación Power BI requieren aceptación en servicios reales; los ejemplos de pipeline son descriptivos.

No se incluyen secretos, dependencias instaladas ni datos de empresas reales. Los nombres de repositorio son convenciones que debes crear en tu cuenta.
