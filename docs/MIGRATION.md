# Migración v1 → 2.0

Esta entrega es un paquete completo versionado. Conserva el ZIP v1 y sus evidencias.

1. Crea una base SQLite o Lakehouse DEV vacío. Cambian Bronze, tipos, contrato de hash, firma de checkpoints y DDL de control. `CREATE TABLE IF NOT EXISTS` no migra una tabla existente.
2. Instala todos los módulos y configura recursos. Usa los 66 CSV originales verificados; no borres las anomalías deliberadas.
3. Procesa histórico y diez deltas. Contrasta claves finales, rechazo, repetición y medidas Gold. Compara dinero con la misma regla de redondeo por línea.
4. Ejecuta los casos metadata 10→12 y cambio tardío 11, conflicto igual versión, pérdida de respuesta después de commit y recuperación. Los conteos de un reintento no reconstruyen los efectos originales.
5. Compara la reconstrucción en PRE con la salida vigente. Los hashes de SQLite y Spark no son intercambiables: uno conserva valores Madrid para simular y el otro normaliza tipos y UTC. Compara claves, atributos canónicos y medidas.
6. Promueve el candidato aceptado y prepara su carga en destino. Cambiar código no restaura datos, esquemas ni modelos. Conserva el estado compatible al que podrías volver.

La publicación Gold del laboratorio se consume después de cerrar sus siete salidas. Si un consumidor debe consultar durante la carga, diseña preparación y cambio de referencias o una estrategia de versiones compatible con ese consumidor. El control de siete checkpoints no crea atomicidad multitabla.

## De 2.0 a la ampliación 2.1

Conserva el ZIP 2.0. La ruta CSV sigue disponible. El perfil mixto requiere un destino vacío propio porque añade procedencia anidada a Bronze y utiliza otra identidad de publicación/firma. No apuntes dos perfiles al mismo Lakehouse.

La configuración mixta selecciona manifest.multiformat.json. El maestro NB_110 procesa el histórico configurado cuando EXPORT_PATH está vacío; en ejecución diaria informa únicamente la publicación actual. Los maestros CSV anteriores mantienen su recorrido.

Para ML local prepara variables con `--database build/multiformat/logistica360.db`. En Fabric, apunta CONFIG_PATH de NB_400 y NB_430 a la configuración mixta: esas entradas reconstruyen su firma efectiva antes de comprobar el corte. NB_410 y NB_420 conservan su ciclo de candidata y aprobación. La validación real de estos notebooks en el servicio sigue pendiente.
