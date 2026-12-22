# Fuentes CSV, JSON y JSONL en LOGISTICA360 2.1

## Qué se ha añadido

Esta ampliación conserva las seis entidades y todos los CSV anteriores. Añade una ruta alternativa con cuatro entidades CSV, expediciones JSON paginadas e incidencias JSONL. Cambia la representación de origen; las reglas de negocio, claves, tipos y proyecciones dimensionales siguen siendo las mismas.

| Entidad | Fuente utilizada en la ruta mixta | Destino de estado | Clave de MERGE |
|---|---|---|---|
| clients | CSV | silver.clients | client_id |
| carriers | CSV | silver.carriers | carrier_id |
| orders | CSV | silver.orders | order_id |
| order_lines | CSV | silver.order_lines | order_id + line_number |
| shipments | JSON con data y pagination | silver.shipments | shipment_id |
| incidents | JSONL con un evento de upsert por línea | silver.incidents | incident_id |

Los eventos representan versiones de una incidencia operativa. Su clave de negocio es incident_id, aunque existan varias versiones en diferentes publicaciones. No se crea una séptima entidad genérica ni se inventan más entregas. Gold conserva sus cuatro dimensiones y tres hechos, incluido fact_incident.

## Empieza por el ejemplo pequeño

Abre [una expedición JSON](../data/examples/multiformat_small/shipments.page_001.json), [las incidencias JSONL](../data/examples/multiformat_small/incidents.events.jsonl) y [su manifiesto](../data/examples/multiformat_small/manifest.multiformat.json). El ejemplo tiene dos pedidos, tres expediciones, una incidencia y sus referencias. Cada página JSON contiene una expedición: permite entender la paginación sin abrir miles de registros.

Desde la raíz del proyecto:

```bash
python scripts/run_multiformat.py --config config/config.multiformat.small.local.json
```

La salida se guarda en `build/multiformat_small/`. Repite el comando: los checkpoints deben producir SKIPPED. Para recorrer el histórico y los diez deltas con la misma ruta:

```bash
python scripts/validate_raw.py --include-scenarios
python scripts/validate_multiformat_data.py --include-scenarios
python scripts/run_multiformat.py
# Opcional, después del histórico:
python scripts/run_multiformat.py --export-path data/raw/scenarios/dispatch_2026-10-21/export_001
```

La configuración mixta utiliza su propia base SQLite y Landing, separadas de la demostración CSV. El escenario de despachos sigue siendo opcional. En ambos recorridos, los datos de negocio son equivalentes a sus CSV de referencia.

## Dónde están los datos completos

Al lado de cada publicación `data/raw/initial`, `data/raw/daily/.../export_001` y del escenario opcional aparecen:

- `manifest.multiformat.json`: seis entradas lógicas, formato y partes físicas con conteos y SHA-256.
- `shipments.page_001.json` y páginas adicionales cuando corresponde.
- `incidents.events.jsonl`: una versión de incidencia por línea; un archivo de cero bytes es válido si su manifiesto indica cero registros.

En las doce publicaciones hay 16 páginas JSON y 12 archivos JSONL. El ejemplo pequeño es adicional y está fuera del histórico. Los 66 CSV originales y los seis del escenario conservan exactamente sus bytes.

## JSON de expediciones

Cada respuesta contiene `schema_version: shipment.api.v1`, `entity: shipments`, `pagination` y `data`. Los campos de ruta, agenda, carga y costes se organizan en objetos anidados. `actual_delivery_at` puede ser null. Las distancias son números enteros; los decimales monetarios y de peso se conservan como cadenas para mantener el valor exacto del contrato antes de tipar en Silver.

Las páginas están fijadas por el manifiesto. Se verifica hash, número de página, total de páginas, total de registros, siguiente archivo y número de objetos por página. No se siguen enlaces externos ni se acepta una ruta arbitraria tomada de next_file. Cambiar una página implica cambiar su hash y la identidad de publicación.

Estas respuestas simulan una API ya capturada en archivos. El paquete no levanta un servidor HTTP ni acredita una conexión a una API empresarial. En Fabric, GitHub puede entregar estos mismos archivos por el commit fijado del repositorio.

## JSONL de incidencias

Cada línea contiene `schema_version: incident.event.v1`, `event_type: incident.upsert` y `payload`. La descripción está anidada en `payload.details.description`. El lector obtiene una fila por línea y proyecta los atributos esperados por incidents.

La ejecución es por lotes de publicaciones. El formato JSONL permite representar eventos, pero no activa automáticamente un motor de streaming. Un mensaje con versión posterior cambia la incidencia si cambia su contenido; si solo avanza updated_at, se contabiliza como actualización de metadatos. Un mensaje antiguo no debe sustituir el estado más reciente.

## Landing, Bronze, Silver y Gold

```mermaid
flowchart TB
  C["Cuatro CSV"] --> L["Landing: bytes originales y hashes"]
  J["JSON paginado: expediciones"] --> L
  E["JSONL: incidencias"] --> L
  L --> B
  B --> S["Silver: tipado, calidad y MERGE"]
  S --> P["Planes de claves afectadas"]
  P --> G["Gold: MERGE dimensional"]
```

La recepción verifica y conserva los archivos byte a byte. Bronze mantiene `source_format`, `source_path`, SHA del archivo, payload normalizado de transporte y `source_payload_json` anidado. En Spark ese payload se reconstruye con el esquema declarado: los campos fuera de la proyección permanecen en el archivo original de Landing.

Silver y Gold utilizan los métodos existentes del motor. El adaptador solo sustituye la lectura del manifiesto y Bronze. La comparación de contenido se realiza después de normalizar: cambiar CSV por JSON no convierte por sí solo un cliente, expedición o incidencia en una modificación de negocio.

Cada página tiene su propio registro en control.file_registry y su SHA real; no se presenta un hash agregado como si fuera el hash de un archivo. La auditoría por entidad suma los registros de todas sus partes. Los planes se persisten antes del commit de Silver, como en la ruta CSV.

## PySpark y esquemas

`source_formats.spark_records` usa esquemas explícitos, lectura JSON con multiLine para respuestas completas, lectura JSON por línea para JSONL y explode de data. La selección de atributos anidados se distribuye con Spark. Solo se recogen conteos por archivo, acotados por el máximo de 1.024 partes del manifiesto.

HTTP y verificación de bytes siguen acotados a 25 MiB por archivo en el driver. La referencia SQLite decodifica de forma local con un límite de filas. El consumidor Spark no recoge las entidades al driver para transformarlas.

El validador local rechaza claves JSON repetidas, NaN y versiones de sobre desconocidas. Spark usa FAILFAST y opciones JSON estrictas, pero no debe asumirse que detecta todas las mismas ambigüedades sintácticas, especialmente claves repetidas. La validación previa del publicador/CI es parte del contrato y debe ejecutarse antes de publicar los archivos.

Los campos adicionales de negocio se conservan en Landing y quedan fuera de la proyección contratada. Incorporarlos al modelo exige actualizar contrato, proyección, hash y pruebas. Los cambios incompatibles deben usar otra versión de sobre.

Las fechas conservan el contrato del raw sintético: hora Madrid sin offset. Una API real que aporte Z u offsets necesita un adaptador temporal propio; no apliques dos veces una conversión de zona. El formato de archivo no determina el significado de sus fechas.

## Ejecutar en Fabric

1. Crea y adjunta un Lakehouse DEV separado, por ejemplo `lh_logistica360_multiformat_dev`. Las tablas tienen los mismos nombres que la ruta CSV: no ejecutes ambas rutas sobre el mismo destino.
2. Sube todos los módulos de lib y los nuevos archivos de datos al repositorio de demostración.
3. Copia `config.multiformat.fabric.example.json` como `config.multiformat.fabric.json` en la carpeta Files de configuración. Resuelve repositorio, Key Vault, Environment y permisos igual que en la ruta original.
4. Importa `NB_110_Multiformat_Master` y fija SOURCE_COMMIT_SHA si lo proporciona un pipeline. La instancia conserva la misma revisión para su recorrido completo.
5. En una ejecución diaria informa EXPORT_PATH; para todo el histórico déjalo vacío. Mantén concurrencia 1 y confirma las siete tablas Gold del mismo lote/firma antes de consumo o ML.

La configuración efectiva añade a code_version un sufijo con el hash de los dos módulos del adaptador. Cambiar su código invalida los checkpoints del perfil mixto. La auditoría conserva además la versión declarada en la configuración efectiva y su hash. No cambies código durante una ejecución.

## Comprobar y regenerar

```bash
python -m unittest discover -s tests -p test_multiformat.py -v
# Entorno local independiente, con Java y requirements-spark-local.txt:
LOGISTICA_SPARK_TESTS=1 python -m unittest discover -s tests -p test_multiformat_spark.py -v
python scripts/smoke_spark_pipeline.py --multiformat
python scripts/generate_multiformat_data.py
```

El generador produce equivalentes deterministas desde los CSV existentes; acepta archivos ya idénticos y bloquea colisiones diferentes antes de escribir. No modifica los CSV ni sus manifiestos originales. El [contrato de formatos](../contracts/source_formats.json) enumera los caminos de proyección. Los resultados ejecutados se registran en [VALIDATION_MULTIFORMAT.md](VALIDATION_MULTIFORMAT.md).

Referencia de lectura JSON: https://spark.apache.org/docs/4.0.1/sql-data-sources-json.html

## Continuidad con PyTorch

En local, `prepare_features.py --database build/multiformat/logistica360.db --output build/features_multiformat.csv` utiliza el estado Silver de la ruta mixta. Como sus atributos canónicos son equivalentes, no se modifica la arquitectura de la red por cambiar el formato de origen. Deben conservarse corte, población y contrato de variables.

En Fabric selecciona la configuración mixta en NB_400 y NB_430. Esas entradas aplican effective_config para comprobar los mismos checkpoints que NB_110. Mantén separados el ciclo de entrenamiento/aprobación y la inferencia diaria. La candidata incluida sigue siendo la referencia CPU de 2.0, identificada con su propio manifiesto y hashes; no se presenta como un reentrenamiento nuevo.
