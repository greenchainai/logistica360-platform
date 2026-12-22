# Preparación y ejecución Fabric

1. Crea `ws_logistica360_dev`, capacidad habilitada y un Lakehouse con esquemas. Adjunta ese Lakehouse a todos los notebooks.
2. Sube **todos los `.py` de `lib/`** a `Files/logistica360/lib/`. Mantén sus nombres. Importar únicamente el módulo original ya no es suficiente.
3. Copia `config.fabric.example.json` a `Files/logistica360/config/config.fabric.json`. Completa repositorio, vault y secreto. Sustituye `code_version` por el SHA real de tu entrega y conserva `release_version` por separado.
4. Provisiona el secreto GitHub y prueba la identidad desatendida. No pongas valores secretos en JSON o celdas. La configuración de red y autorización sigue siendo propia de cada entorno.
5. Importa los `.ipynb` y selecciona Environment/runtime compatible. No instales `pyspark` o `delta-spark` sobre Fabric: son componentes del runtime. Instala y registra únicamente las dependencias ML necesarias en su Environment.
6. Ejecuta control e ingesta. El maestro `NB_999_Master_All` conserva una sola revisión GitHub para su recorrido. Para capas separadas, resuelve y pasa `SOURCE_COMMIT_SHA` a todos los hijos. Si cambia el commit, cambia la identidad de publicación y el proceso debe fallar antes de mezclar capas.
7. Procesa histórico y después deltas ordenados. Configura concurrencia 1 y prohíbe escrituras manuales durante la ventana. `single_writer_ack` es una declaración de esta precondición.
8. Confirma los siete Gold del mismo `batch_id` y firma. Pasa ese identificador como `BATCH_ID` al proceso ML. La candidata se entrena aparte; las ejecuciones diarias puntúan con una versión aprobada.

## Lo que se distribuye

`fabric_pipeline.py` no convierte entidades a listas ni usa `collect` para transformar filas de negocio. Usa expresiones Spark, ventanas, joins y Delta. Las recogidas al driver corresponden a agregados de métricas o registros pequeños de control. HTTP y su límite de 25 MiB permanecen en el driver. El puente ML realiza una transferencia explícita después de contar y limitar filas.

Spark utiliza UTC. El raw sintético es Madrid sin offset. En las horas ambiguas del cambio de horario, la fuente real debe aportar un desplazamiento o una política inequívoca; el laboratorio no acredita disponibilidad histórica empresarial. Al recoger timestamps Python, el huso del driver puede cambiar su representación: comprueba la semántica con funciones Spark y serializa UTC explícito en las fronteras ML.

## Aceptación pendiente en el servicio

Ejecuta permisos reales, lectura por commit, histórico/delta/repetición, conflicto de versión, metadata posterior y versión intermedia, interrupción después de commit, cierre Gold, inferencia y contraste Power BI. Conserva runtime, identidad, métricas Spark y versiones Delta. Las pruebas locales no equivalen a esas comprobaciones.

## Planes de cambios

En cada lote, Silver persiste primero un plan Delta por entidad bajo `change_plans` (por defecto, carpeta hermana de Landing). Debe estar en OneLake con acceso del mismo Lakehouse. Configura `change_plan_root`, por ejemplo `Files/logistica360/change_plans`, cuando Landing use una estructura distinta. Gold carga esos planes y propaga las claves afectadas sin recoger entidades al driver. Conserva los planes y limita concurrencia a una publicación completa. Consulta [INCREMENTAL_MERGE.md](INCREMENTAL_MERGE.md).

Para el perfil alternativo CSV/JSON/JSONL utiliza un Lakehouse separado y NB_110; consulta [JSON_AND_JSONL.md](JSON_AND_JSONL.md). Los comandos de esta guía describen la ruta CSV original.
