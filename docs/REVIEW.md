# Revisión del paquete v1

| Hallazgo verificado | Cambio en v2 |
|---|---|
| No existía implementación PyTorch | Preparación, entrenamiento, baseline, selección, persistencia, aprobación e inferencia; scripts y notebooks |
| updated_at formaba parte del hash | Hash de negocio separado y rama de avance de metadata |
| Normalización y lecturas completas en el driver Fabric | Nuevo motor de DataFrames distribuidos |
| El simulador borraba/reinsertaba filas sin índice único | Upsert indexado por clave y clasificación de conflictos antes de mutar |
| Gold evaluaba todas las filas diariamente | Planes duraderos y claves afectadas, con propagación de cambios de padres a hechos |
| Tests dependían de una base creada previamente | Fixtures temporales autónomas |
| Generador ejecutaba trabajo al importarlo y recorría repetidamente expediciones | main explícito, salida controlada e índice por pedido |
| dim_date dependía de fechas observadas | Calendario continuo parametrizado |
| Landing podía sobrescribir bytes ya existentes | Comprobación de colisión inmutable |
| Checkpoints no vinculaban transformaciones | Firma de código efectivo, entorno y contrato/configuración |
| Error de transporte perdía estado HTTP en auditoría | Código seguro GITHUB_HTTP_nnn y clasificación de fallos de contrato |
| Evidencias históricas podían confundirse con actuales | VALIDATION_REPORT_v1_HISTORICAL.json separado |

Se conservaron los CSV y las anomalías didácticas. La regeneración se comparó con los 66 archivos originales. La revisión no incluye acceso a una suscripción, despliegue real o publicación de informes.

## Coherencia con el libro

La implementación usa `line_amount` como importe de línea por compatibilidad con v1; al definir el modelo Power BI debe mapearse a esa columna. El libro puede usar `net_amount` como nombre conceptual: no copies el identificador sin adaptar el esquema real. El raw es `raw_v2`; el contrato de hash de esta implementación se llama `content_v2` y no se compara con hashes de ediciones anteriores.

SQLite y Spark comparten reglas y claves, pero representan tipos y horas de forma distinta. Las cifras predictivas nuevas se consultan en el manifiesto ejecutado, no se atribuyen a la red a partir de la baseline del manuscrito. Las capturas del libro requieren ejecutar además el flujo en Fabric y Power BI.

## Resultado de la revisión

La entrega conserva los 66 CSV de v1 y añade un escenario separado de seis archivos para mostrar 732 inferencias elegibles. Los comandos PyTorch, pesos candidatos y gráficas ya existen; no son fragmentos pendientes de implementar. La base 2.0 incluía 29 notebooks emparejados y 32 pruebas correctas. Consulta [VALIDATION.md](VALIDATION.md) para cifras, límites y resultados de la baseline.

El cambio incremental reduce candidatos Gold en este laboratorio; no se atribuye al servicio Fabric una medición local. Se mantienen una referencia completa y planes anteriores al commit para comprobar corrección y recuperación.

## Ampliación 2.1

Se añaden datos de negocio JSON/JSONL, un adaptador local/PySpark, manifiestos por formato y un ejemplo pequeño. La entrega actual tiene 30 notebooks y 43 casos comprobados. Las evidencias vigentes están en [VALIDATION_MULTIFORMAT.md](VALIDATION_MULTIFORMAT.md).
