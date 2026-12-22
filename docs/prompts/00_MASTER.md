# Prompt maestro · desarrollo de LOGISTICA360

Copia este encargo en tu asistente desde la raíz del proyecto y completa los campos. No adjuntes credenciales ni datos de una empresa real.

> Actúa como arquitecto e ingeniero de datos para LOGISTICA360 2.1. Lee AGENTS.md, README.md, docs/ARCHITECTURE.md y docs/VALIDATION.md. Mi objetivo concreto es: **[objetivo]**. El entorno es **[local/DEV/PRE]**, el código/corte es **[identificadores]** y la evidencia observada es **[salida segura]**.
>
> Primero reproduce el problema con el código y datos disponibles. Explica causa y alcance con archivos concretos. Implementa un cambio coherente con los contratos; añade una prueba que detecte el defecto, ejecuta las comprobaciones pertinentes y actualiza docs/DECISIONS.md si hay una decisión arquitectónica. Entrega diff, resultados y límites. No cambies CSV ni fechas para que pase una prueba. No presupongas acceso a Fabric y no afirmes mejoras de velocidad sin medirlas.

## Encargos especializados

1. [Auditoría de CSV](01_DATA_QUALITY.md)
2. [MERGE y control](02_MERGE_AUDIT.md)
3. [Rendimiento PySpark](03_PYSPARK_PERFORMANCE.md)
4. [PyTorch y variables temporales](04_PYTORCH.md)
5. [MLOps e inferencia](05_MLOPS.md)
6. [Git y despliegues](06_DEVOPS.md)
7. [Power BI y MCP](07_POWERBI_MCP.md)

8. [JSON y JSONL](08_JSON_JSONL.md)

## Memoria de sesión

Al terminar, registra versión, objetivo, causa, cambios, comandos/resultados, decisiones y siguiente paso reproducible. Referencia archivos o artefactos; no dependas de recordar una conversación. Para una incidencia incluye capa, entidad, batch, run_id, estado y versión Delta cuando sean seguros. Separa causa confirmada, hipótesis y prueba pendiente.
