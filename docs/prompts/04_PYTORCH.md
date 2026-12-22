# Prompt · Experimento temporal con PyTorch

## Contexto que debe leer el asistente

lib/ml_pipeline.py, lib/ml_features.py, docs/PYTORCH.md y artifacts/reference_model. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en experimento temporal con pytorch para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Inspecciona disponibilidad de variables al despacho, maduración de etiquetas, separación por pedido, transformaciones aprendidas solo en entrenamiento y selección de umbral en validación. Compara una mejora con la baseline sobre el mismo conjunto. Prueba se consulta solo después de cerrar la elección.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Contrato de siete variables, cortes, conteos/exclusiones, métricas reales, curvas, artefactos y recarga; no atribuyas a PyTorch métricas históricas de logística. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.
