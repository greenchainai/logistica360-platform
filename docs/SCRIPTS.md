# Mapa de programas

El punto de entrada compatible `Engine(cfg)` crea la referencia SQLite. `Engine(cfg, spark)` crea el motor distribuido Fabric. Los notebooks NB_00, NB_B01–B06, NB_S01–S06, NB_G01–G07, maestros por capa y NB_999 conservan sus nombres de v1.

Consulta README para comandos y docs/PYTORCH para las cuatro entradas NB_400–NB_430. Los scripts `.py` y sus notebooks tienen el mismo código; las celdas de parámetros permiten resolver configuración y commit de datos. Subir los `.py` no despliega por sí solo pipelines.

Utilidades nuevas: validate_raw, generate_raw_v2, publish_export, benchmark_local, prepare_features, train_pytorch, approve_model, predict_pytorch, run_ml y register_mlflow. Las utilidades CLI utilizan main; importarlas no genera datos ni inicia entrenamiento.

`lib/incremental.py` persiste planes y deriva alcances Gold. `generate_dispatch_scenario` añade el escenario opcional sin modificar el original; `smoke_spark_pipeline` comprueba un fixture de todas las capas y un cambio de pedido contra Gold completo.

## Entradas añadidas en 2.1

- `run_multiformat.py`: histórico/deltas mixtos en SQLite independiente.
- `generate_multiformat_data.py`: equivalentes JSON/JSONL deterministas desde CSV.
- `validate_multiformat_data.py`: hashes, contratos y paridad canónica por publicación.
- `NB_110_Multiformat_Master`: maestro Fabric con la misma lógica Silver/Gold.
- `multiformat_engine.py` y `source_formats.py`: transporte y lectores de los tres formatos.
