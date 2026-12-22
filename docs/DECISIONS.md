# Registro de decisiones

| ID | Decisión | Motivo y coste |
|---|---|---|
| D01 | Conservar raw_v2 byte a byte | Trazabilidad y reproducción de anomalías |
| D02 | SQLite como referencia local separada | Facilita pruebas sin afirmar comportamiento del servicio |
| D03 | Fabric usa expresiones Spark | Evita crecimiento lineal de memoria del driver por entidades |
| D04 | Gold por claves afectadas, plan persistido antes de Silver | Reconstrucción completa disponible para contraste y recuperación controlada |
| D05 | CPU ML con límite de filas | Procedimiento legible y verificable; no entrenamiento distribuido |
| D06 | Aprobación ligada a hashes | Impide puntuar por accidente una candidata distinta |
| D07 | Tres workspaces y candidato inmutable | Mismo contenido validado en PRE antes de PRO |
| D08 | Migración a destino vacío | Evita comparar hashes/esquemas incompatibles |
| D09 | CSV, JSON y JSONL como rutas alternativas de las mismas entidades | Evita dobles cargas y mantiene comparación por contenido normalizado |
| D10 | Esquemas explícitos y páginas fijadas por manifiesto | Controla cambios de contrato y procedencia por archivo |

Para nuevas decisiones añade contexto, alternativas, evidencia, responsable y consecuencia. No conviertas una hipótesis de rendimiento en una garantía.
