# Prompt · Optimización con evidencia

## Contexto que debe leer el asistente

docs/PERFORMANCE.md, lib/fabric_pipeline.py, scripts/benchmark_local.py. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en optimización con evidencia para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Perfila una frontera concreta con el mismo corte y código base. Recoge plan físico, tiempos por fase, bytes, particiones, shuffle y spill cuando el entorno lo permita. Formula una hipótesis y cambia una cosa. No uses collect/toPandas para entidades ni una ventana de tres meses como supuesto CDC. No fuerces broadcast ni repartition sin evidencia.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Mediana/dispersión de cinco ensayos comparables o marca medición pendiente; igualdad de claves/medidas y recuperación; costes y limitaciones. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.

Contrasta `gold_mode: incremental` con `full` en destinos separados. Mide candidatos, archivos/bytes leídos, shuffle y escrituras. Un menor número de filas después del join no prueba por sí solo pruning del escaneo.
