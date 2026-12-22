# Rendimiento: hipótesis, medición y límites

## Cambios concretos

- Fabric deja de recoger tablas completas para normalizar en Python. Tipado, calidad, referencias, ventanas y MERGE se ejecutan con Spark.
- SQLite clasifica antes de mutar y escribe con un índice único y `executemany`/upsert; contar destinos usa `COUNT(*)`, no cargar todas sus filas.
- El generador utiliza un índice pedido→expediciones para evitar recorrer todas las expediciones por cada pedido. Mantiene el orden de llamadas aleatorias: se verifican los CSV byte a byte.
- Se persisten DataFrames reutilizados y se liberan en `finally`. No se añade caché permanente ni se fuerza broadcast sin medir.
- ML usa una muestra limitada antes de transferir al driver y limita hilos CPU. No convierte toPandas en una estrategia distribuida de entrenamiento.

```bash
python scripts/benchmark_local.py --report build/benchmark_local.json
```

El benchmark local genera una base temporal nueva y mide por publicación. `docs/validation/benchmark_local.json` conserva una observación en esta máquina. No demuestra reducción de tiempo en Fabric ni dimensiona una capacidad. Para comparar cambios de forma fiable usa cinco repeticiones, mismas entradas, recursos y condiciones de caché; informa mediana y dispersión.

## Medición en Fabric

Registra código, runtime, capacidad, otras cargas, corte, bytes de entrada, particiones/archivos, filas de fuente y destino, filas modificadas, tiempo de sesión y tiempo por actividad. Guarda plan físico y evidencia de shuffle, skew y spill. Aísla recepción HTTP, arranque de Spark, lectura, transformación, MERGE y validaciones.

Gold filtra las fuentes por claves afectadas, con propagación de dependencias y planes persistidos ANTES del commit de Silver. La configuración `gold_mode: full` conserva la reconstrucción completa como referencia de corrección. La carga inicial y el calendario permanecen completos. Véase [INCREMENTAL_MERGE.md](INCREMENTAL_MERGE.md).

La reducción de filas candidatas y escrituras se mide en auditoría. Un filtro por claves no garantiza menos bytes leídos: depende del plan físico, estadísticas y disposición de archivos. MERGE puede reescribir archivos que contienen otras filas; no equivale a actualizar bytes individuales. No se afirma una mejora porcentual del tiempo en Fabric sin ejecutarlo en esa plataforma.

No uses una ventana de tres meses sobre fecha de creación para afirmar que capturas todas las modificaciones. Exige updated_at fiable con solape/deduplicación o compara snapshots completos. Una ausencia en un snapshot filtrado no autoriza DELETE.

La política de un escritor es una precondición de clasificación y atribución de métricas. Aumentar paralelismo sin revisar destinos y tablas de control puede invalidar los contadores aunque Delta resuelva conflictos.

## Fuentes

- https://spark.apache.org/docs/latest/sql-performance-tuning.html
- https://docs.delta.io/delta-update/
- https://docs.delta.io/delta-utility/

## Formatos en 2.1

La comparación CSV/JSON/JSONL utiliza los mismos datos canónicos y MERGE. El JSON anidado añade bytes y trabajo de parsing; su flexibilidad no demuestra mayor velocidad. Mide formato, páginas, compresión, bytes leídos y coste de esquema con el mismo corte y recursos. Las pruebas de equivalencia verifican corrección, no son un benchmark de formatos.
