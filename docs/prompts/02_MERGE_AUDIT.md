# Prompt · MERGE, idempotencia y auditoría

## Contexto que debe leer el asistente

lib/logistica360.py, lib/fabric_pipeline.py, sql y tests/test_pipeline.py. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en merge, idempotencia y auditoría para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Reproduce 10:00 A → 12:00 A → 11:00 B. Debe conservar 12:00 A, contar metadata dentro de unchanged y clasificar la última como stale. Inyecta un conflicto de igual versión y un fallo después de commit. No sumes reintentos ni infieras cero en un resultado desconocido.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Clasificación previa, conteos conciliados, versión atribuida y prueba de recuperación; declara límites transaccionales y de exclusión. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.

Verifica `lib/incremental.py`: plan anterior al commit, reintento tras confirmar Silver, propagación de cambios de padres y equivalencia con Gold completo. Incluye la rama METADATA y un CSV vacío. No elimines esta evidencia para reducir tiempo.
