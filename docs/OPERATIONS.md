# Operación y recuperación

| Síntoma | Primera comprobación | Acción |
|---|---|---|
| Falta un CSV | Manifiesto y entidades esperadas | Mantener lote incompleto; un cero válido lleva cabecera y conteo 0 |
| Hash distinto | Bytes del commit fijado | Detener; no normalizar antes de verificar |
| GitHub 401/403 | Estado seguro, contexto e identidad | Corregir ámbito/caducidad; solo reintentar una limitación temporal explícita |
| Timeout al escribir | Versión Delta e intento | Conciliar antes de repetir; desconocido no es cero |
| Metadata posterior sin cambio | updated_at y hash | Avanzar versión, conservar contenido y contabilizar aparte |
| Gold parcial | Siete checkpoints de mismo batch/firma | Mantener el último corte confirmado para consumo previsto |
| Inferencia fallida | Aprobación, hashes, contrato y conjunto | Conservar predicción previa con fecha; no sustituir por probabilidad 0 |
| DAX incoherente | Grano, filtros y relaciones | Contrastar con Gold antes de modificar fórmulas |

Cada actividad registra RUNNING y terminal SUCCESS/SKIPPED/FAILED. Para un éxito:

`received = rejected + deduplicated + inserted + updated + unchanged + stale`

`written = inserted + updated + metadata_updated`

`metadata_updated <= unchanged`. `rows_deduplicated` agrupa repeticiones y versiones superadas dentro de la fuente. `rows_target_total` es un estado, no un volumen acumulable. Bronze registra transporte; Silver/Gold registran efectos por clave. Un fallo con efectos desconocidos mantiene NULL.

Nunca sumes indiscriminadamente todos los éxitos de reintentos. Atribuye cada commit al destino y relaciona recuperaciones con el intento original. La implementación declara el punto no transaccional entre datos y control; para producción añade un registro durable de efectos/commit y ensaya su recuperación.

Un único escritor se configura fuera de esta biblioteca: concurrencia del pipeline y exclusión de escrituras manuales. El booleano de configuración no crea un lock.

## Conservación y copias

Distingue reconstrucción desde Landing de una copia de recuperación. Usa una lista de tablas productivas, un esquema backup separado y un inventario con corte y versiones. Excluye copias anteriores y temporales. Verifica esquema, claves y medidas y ensaya restauración en PRE. La retención de Delta y VACUUM condicionan el time travel; el historial no sustituye un plan de copia.

Los payloads de cuarentena del paquete son sintéticos. En una fuente real aplica acceso restringido y retención acordada. No envíes payloads, headers de autorización o tokens al asistente de soporte.

## Recuperación de cambios incrementales

Conserva `change_plans` junto con Landing y las tablas de control. Su ruta incorpora publicación y firma de código/configuración. El plan se confirma antes de Silver y no se recalcula contra un Silver ya actualizado. Si falta un plan de un lote incremental, se detiene Gold; restaura el plan o reconstruye un destino de referencia con `gold_mode: full` y valida antes de sustituirlo. No borres watermarks para forzar la continuación.

Procesa un lote completo antes del siguiente y configura concurrencia 1 en el orquestador. La declaración `single_writer_ack` no implementa por sí sola un bloqueo distribuido.
