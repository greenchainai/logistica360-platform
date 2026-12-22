# Cambios · 2.0.0 · 13 de diciembre de 2026

## 2.1.0 · 13 de diciembre de 2026

- Expediciones JSON paginadas, anidadas y con valores null; incidencias JSONL con sobre de eventos.
- Manifiestos mixtos y registro individual de páginas, conservando todos los CSV y manifiestos anteriores.
- Adaptador local/PySpark que reutiliza Silver, planes incrementales y MERGE Gold.
- Ejemplo pequeño ejecutable, configuraciones separadas, notebook maestro y validador de equivalencia.
- Pruebas de paginación, integridad, contratos, nulos, archivos vacíos, repetición y paridad CSV/JSON/JSONL.


## Cambios incompatibles

- Nuevo `FabricEngine`: normalización, calidad, deduplicación, relaciones y Gold con DataFrames. Bronze sustituye solo la partición de publicación y preserva repeticiones exactas.
- Hash de contenido separado de `updated_at`; rama de avance de metadata, contador `rows_stale` y contabilidad explícita de escrituras físicas.
- Firma de checkpoint ligada a entorno, versión declarada, hash de código efectivo y contrato/configuración de transformación.
- Fechas UTC en el motor Spark. SQLite conserva las cadenas Madrid del contrato para su referencia local; ML las convierte explícitamente a UTC. Sus hashes no deben intercambiarse entre backends.
- Calendario continuo parametrizado, no un conjunto de fechas observadas.

## Añadidos

- Ciclo CPU PyTorch completo, red 7→16→8→1, 273 parámetros, baseline logística, separación temporal, umbral en validación, recarga y aprobación verificadas por hash.
- Scripts y notebooks de preparación, entrenamiento, aprobación e inferencia Fabric.
- Validación de 66 CSV, regeneración determinista sin efectos al importar, publicador Git con verificación previa y benchmark local.
- Tests autónomos y adversariales; evidencia histórica v1 separada de resultados v2.
- Guías Markdown de arquitectura, migración, operación, rendimiento, despliegue, PyTorch, Power BI/MCP y ocho prompts de trabajo.

## Datos

Los 66 CSV originales permanecen byte a byte. El generador reproduce esos archivos, incluidas las correcciones sintéticas v2 y las dos anomalías deliberadas.

### Ampliación incremental de esta revisión

- Gold por claves afectadas; dependencias pedido→líneas/expediciones→incidencias.
- Plan JSON en el simulador y Delta en Spark, persistido antes del MERGE de Silver y reutilizado en recuperación.
- No se ejecuta MERGE Delta cuando no hay altas, cambios ni avances de versión.
- Contraste del resultado incremental con reconstrucción completa; no se atribuyen tiempos locales a Fabric.
