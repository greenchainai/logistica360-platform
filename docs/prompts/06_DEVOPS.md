# Prompt · Control Git y entrega en tres entornos

## Contexto que debe leer el asistente

docs/DEPLOYMENT.md, .github/workflows/ci.yml, azure-pipelines.yml, fabric/pipeline_blueprint.json y config. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en control git y entrega en tres entornos para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Prepara un candidato revisable por SHA, dependencias y hash efectivo. Verifica qué definiciones admite el tenant y qué requiere provisión adicional. Promueve el contenido aceptado de PRE a PRO; no sincronices un main que avanzó durante las pruebas. No transportes secretos ni presupongas que las filas Delta se despliegan con los elementos.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Matriz DEV/PRE/PRO, inventario, reglas soportadas, pruebas, ficha de entrega y recuperación. Marca blueprint y pasos no ejecutados de forma explícita. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.
