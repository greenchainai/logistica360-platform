# Prompt · Auditoría de CSV

## Contexto que debe leer el asistente

scripts/validate_raw.py, lib/data_validation.py, docs/data_dictionary.json, data/raw y docs/RAW_V2_CORRECTIONS.json. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en auditoría de csv para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Verifica manifiestos, bytes, 66 cabeceras, conteos, claves compuestas, versiones y referencias acumuladas. Distingue vacío válido, ausencia, repetición exacta y conflicto. Reproduce las dos anomalías esperadas sin repararlas. Propón una evolución del contrato en otra carpeta si hay una necesidad nueva.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Reporte por publicación, reglas y claves afectadas; prueba de archivo truncado y delta vacío; comparación SHA de cualquier archivo tocado. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.
