# Prompt · Aprobación e inferencia recuperable

## Contexto que debe leer el asistente

lib/ml_pipeline.py, lib/ml_fabric.py, scripts/NB_400* a NB_430* y docs/OPERATIONS.md. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en aprobación e inferencia recuperable para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Revisa hashes, orden de columnas, normalización, elegibilidad, esquema vacío y clave lógica de predicción. Demuestra que un reintento no crea otra puntuación y que un artefacto corrupto o no aprobado bloquea escritura. Distingue recibo de laboratorio de autorización corporativa.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Pruebas de corrupción, falta de aprobación, conjunto vacío y repetición; trazabilidad corte/modelo; plan de rollback compatible y puntos no atómicos. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.
