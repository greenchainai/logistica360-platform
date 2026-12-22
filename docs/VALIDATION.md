# Validación de la base LOGISTICA360 2.0.0

Revisión: 13 de diciembre de 2026. Evidencias JSON y logs en [validation/](validation/). Cada resultado corresponde al entorno descrito; las versiones no se presentan como las últimas disponibles.

| Comprobación ejecutada | Resultado |
|---|---|
| Contratos, hashes, claves y referencias de datos originales | 66 CSV, once publicaciones; un rechazo y un duplicado deliberados |
| Conservación y regeneración del raw original | 66 archivos idénticos byte a byte a v1 |
| Escenario opcional de despachos | Seis CSV adicionales; 72 en validación ampliada; 732 cambios de expedición |
| Suite ETL/SQLite | 19 pruebas correctas |
| Suite CPU PyTorch | Seis pruebas correctas; entrenamiento real, recarga, aprobación e idempotencia |
| Suite HTTP simulada | Cuatro pruebas correctas; reintentos, límites y errores sin credenciales |
| Suite Spark/Delta local | Tres pruebas correctas; metadatos/versión, tipado UTC y Gold incremental |
| Gold incremental frente a reconstrucción | Siete tablas iguales; prueba local compara filas y hashes; Spark contrasta proyecciones distribuidas |
| Recuperación de planes | Plan original reutilizado tras confirmar Silver, en SQLite y Spark |
| Orquestación completa Spark/Delta | PASS: seis Bronze, seis Silver y siete Gold; segundo lote de pedido modificado; Gold incremental igual a completo |
| Notebooks | 29 sin salidas; equivalencia de AST con sus scripts Python |

Son 32 pruebas automatizadas correctas en las ejecuciones registradas. El [smoke test completo por capas](validation/spark_smoke_report.json) tiene su evidencia separada y también pasó; no se contabiliza como otras 32 pruebas. El intérprete comprobado es Python 3.12.16; Spark 4.0.1 y Delta 4.0.0 son componentes de la prueba local, no una instalación sobre Fabric.

## Resultados de negocio y candidatos

El histórico y sus diez deltas terminan con 1.050 clientes, 30 transportistas, 11.000 pedidos, 27.572 líneas, 13.215 expediciones y 1.939 incidencias en Silver. Gold contiene un calendario continuo de 381 días y los tres hechos se concilian con sus granos Silver. El importe usa redondeo por línea, antes de sumar.

En [benchmark_local.json](validation/benchmark_local.json), Gold evaluó 51.898 candidatos frente a 468.942 candidatos de una referencia completa para esos once cortes. La reducción del 88,9 % mide filas candidatas, no bytes escaneados ni aceleración en Fabric. El tiempo es una observación local única, con otras cargas posibles; no demuestra una mejora porcentual de producción.

## PyTorch ejecutado

[El manifiesto](../artifacts/reference_model/manifest.json) identifica la candidata, los hashes, cortes, normalización, versiones y métricas. Se entrenó con 7.467 filas; validación tiene 1.618 y prueba 2.120. La red posee 273 parámetros.

| Métrica en prueba | PyTorch | Regresión logística |
|---|---|---|
| ROC AUC | 0,6364 | 0,6266 |
| Precision | 0,3932 | 0,3969 |
| Recall | 0,7304 | 0,7361 |
| Coste 3·FN + FP | 1.357 | 1.339 |

La red mejora AUC en esta muestra, pero pierde frente a la baseline en el coste elegido. El ejemplo enseña a medir y comparar; estos datos no justifican promover la red por su complejidad. No se ha estimado significación ni utilidad comercial.

Las gráficas de [curva de aprendizaje](../artifacts/reference_model/learning_curve.png) y [matriz de confusión](../artifacts/reference_model/confusion_matrix.png) proceden del entrenamiento real. El corte original tiene cero pendientes despachadas; el escenario opcional permite 732 inferencias. [ml_inference.json](validation/ml_inference.json) registra 732 altas en la primera ejecución y cero escrituras al repetirla. El recibo de aprobación usado para esa prueba era sintético y no se distribuye con los pesos.

## Reproducir

```bash
python scripts/validate_raw.py --include-scenarios
python -m unittest discover -s tests -p test_pipeline.py -v
python -m unittest discover -s tests -p test_github.py -v
# Con dependencias de requirements-ml.txt y torch CPU:
python -m unittest discover -s tests -p test_ml.py -v
# En un entorno local separado con Java y requirements-spark-local.txt:
LOGISTICA_SPARK_TESTS=1 python -m unittest discover -s tests -p test_fabric.py -v
python scripts/smoke_spark_pipeline.py
```

La primera resolución de JARs Delta necesita Maven accesible. Alternativamente `LOGISTICA_DELTA_JARS` admite rutas locales separadas por comas. No se empaquetan binarios Spark/Java ni dependencias instaladas.

## Pendiente en servicios reales

No se ha accedido a un tenant Fabric ni autenticado contra Key Vault/GitHub, desplegado DEV/PRE/PRO, ejecutado CI remoto, MLflow ni Power BI/MCP. Deben probarse identidades programadas, permisos, red, runtime Fabric, importación de notebooks, planes físicos, recuperación y publicación del informe en esos entornos. La configuración y los planos de pipeline son ejemplos preparados para esa aceptación.

## Integridad del paquete

El ZIP incorpora `PACKAGE_MANIFEST.json` con tamaño y SHA-256 de cada archivo, excluyendo el propio inventario. Se verificaron CRC, hashes y exclusiones de salidas temporales, bases locales, dependencias instaladas y recibos de aprobación. El inventario comprueba integridad, no acredita una firma de autor.

La ampliación 2.1 conserva esta evidencia histórica de la base. La regresión actual y los nuevos casos se documentan en [VALIDATION_MULTIFORMAT.md](VALIDATION_MULTIFORMAT.md).
