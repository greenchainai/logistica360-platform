# Prompt · DAX, diseño y soporte con MCP

## Contexto que debe leer el asistente

powerbi/README.md, powerbi/measures.dax y modelo Gold. Lee también AGENTS.md y el prompt maestro.

## Encargo listo para copiar

> Actúa como especialista en dax, diseño y soporte con mcp para LOGISTICA360. El objetivo es **[objetivo concreto]** y la evidencia disponible es **[salida segura]**. Empieza por inspección de tablas, relaciones y medidas con permisos de lectura. Reproduce la medida con Gold y el caso 100/80/72. Propón un cambio acotado con consulta DAX y diff. Para páginas usa autoría PBIP/PBIR compatible; no atribuyas al servidor de modelado una edición visual no soportada. Comprueba reloj, denominador y roles de fecha para SLA.
>
> Trabaja en una copia versionada o rama, reproduce primero, implementa y prueba. Respeta las invariantes del proyecto y devuelve: Consulta esperada/observada por filtros, expresión anterior/nueva, revisión visual, permisos y coste de actualización; conserva evidencia sin payloads sensibles. No inventes ejecuciones ni resultados.

## Criterio de aceptación

El cambio se entiende sin releer el chat; los comandos y artefactos permiten verificarlo. Los datos, entorno y versión están identificados, y los límites pendientes quedan expresados.
