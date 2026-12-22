# MERGE incremental: modificar lo que cambia

## Contrato de actualización

Cada entidad mantiene su clave de negocio, `updated_at` y un hash del contenido normalizado. El hash excluye `updated_at` y columnas técnicas. Se compara dentro del mismo contrato de tipos y motor, nunca entre hashes SQLite y Spark.

| Situación | Silver | Gold |
|---|---|---|
| Clave nueva | INSERT | Evalúa la nueva clave y sus dependencias |
| Versión posterior y contenido diferente | UPDATE de negocio | Evalúa las claves afectadas |
| Versión posterior y mismo contenido | Actualiza versión y metadatos técnicos | Evita cambios de negocio; producto puede requerir revisar el ganador de su descripción |
| Misma versión y mismo contenido | Sin escritura | Sin efecto nuevo |
| Versión anterior | Se cuenta como obsoleta; sin escritura | Sin efecto |
| Misma versión y contenido distinto | Error de conflicto | No confirma el lote como correcto |

La rama de versión es necesaria: si se recibe 12 con el mismo contenido que 10 y después llega 11 con otro contenido, aceptar 11 sobrescribiría un estado más reciente. `rows_metadata_updated` forma parte de `rows_unchanged` a efectos de negocio y se suma a las escrituras físicas. No se presenta como cero escrituras.

Delta solo ejecuta MERGE cuando hay altas, cambios de contenido o avances de versión. Gold utiliza comparación de hash para escribir exclusivamente altas o cambios de su propia proyección. Un cambio de un campo Silver que Gold no publica puede originar una evaluación con cero escrituras en Gold.

## Plan antes del commit

1. Fijar publicación y revisión de origen; verificar manifiesto, bytes y contrato.
2. Normalizar, validar referencias y elegir una versión por clave.
3. Persistir el plan con acciones por clave antes de actualizar Silver.
4. Aplicar MERGE y registrar contadores; confirmar el checkpoint Silver.
5. Tras completar las seis entidades, derivar las claves afectadas de Gold a partir de los planes.
6. Construir solo las proyecciones afectadas, aplicar MERGE Gold y registrar auditoría.

El plan es JSON con escritura temporal y sustitución en el simulador, y una tabla Delta por ruta en Spark. Se conserva por lote y firma de código/configuración. Un reintento reutiliza el plan: volver a comparar contra Silver después del commit ocultaría los cambios que Gold aún necesita. Un plan ausente detiene el procesamiento incremental. No hay transacción global entre seis tablas ni garantía de exactamente una vez ante todos los fallos: auditoría y checkpoints son operaciones separadas y deben conciliarse.

```mermaid
flowchart TB
  V["Validar y seleccionar versiones"] --> P["Persistir plan por clave"]
  P --> S["MERGE Silver"]
  S --> C["Confirmar seis entidades"]
  C --> K["Propagar claves afectadas"]
  K --> G["MERGE Gold por hash"]
  R["Reintento tras fallo"] --> P
  P -. "Silver ya confirmado" .-> C
```

La flecha de reutilización representa la recuperación del plan; Gold solo continúa cuando las seis entidades Silver tienen checkpoint válido para el mismo lote y firma.

## Dependencias que se propagan

| Cambio recibido | Candidatos Gold |
|---|---|
| Cliente | Su fila de dim_client |
| Transportista | Su fila de dim_carrier |
| Pedido | Todas sus líneas, expediciones e incidencias dependientes |
| Línea | Su hecho; productos anterior y nuevo |
| Expedición | Su hecho e incidencias dependientes |
| Incidencia | Su hecho |

La dimensión producto selecciona atributos por la versión más reciente entre líneas del mismo código. También se revisan códigos afectados por un avance de versión sin cambio de negocio. El MERGE de dimensión evita escribir si la descripción resultante no cambia. No se borran productos históricos al desaparecer de una relación: la retención del catálogo requiere una política explícita.

## Configuración y comprobación

`gold_mode: incremental` es la opción por defecto. El snapshot inicial y el calendario continuo se construyen completos. `gold_mode: full` sirve para reconstruir una referencia en un destino separado. Cambiar modo modifica la firma de ejecución; no reutilices checkpoints de otra configuración.

La suite local contrasta todas las filas y hashes de las siete tablas Gold con su reconstrucción completa, y comprueba la conservación de un plan tras el commit de Silver. El smoke test Spark incluye una modificación del cliente de un pedido y compara ambos resultados con operaciones distribuidas.

`rows_received` en Gold cuenta candidatos, no el tamaño total de Silver. `rows_target_total` muestra el destino completo. `rows_inserted`, `rows_updated` y `rows_metadata_updated` explican escrituras; `rows_deleted` queda en cero si no existe un contrato explícito de borrado. Un CSV incremental vacío no elimina datos. Usa [PERFORMANCE.md](PERFORMANCE.md) para medir lecturas y tiempos reales.

Mantén un único escritor y no solapes publicaciones. Los planes se retienen durante la ventana de recuperación. Para cambios de lógica o esquema, valida primero en un destino nuevo: no presentes una reejecución de código diferente sobre el estado final como si fuera el procesamiento histórico original.
