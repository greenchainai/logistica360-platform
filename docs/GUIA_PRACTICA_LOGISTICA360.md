# Guía práctica del laboratorio LOGISTICA360

**Libro:** *Del dato a la inteligencia. Diseño y construcción de una plataforma de datos con Microsoft Fabric*  
**Software de referencia:** LOGISTICA360 PLATFORM 2.1.0  
**Versión de esta guía:** 1.0 · 22 de diciembre de 2026  
**Ubicación recomendada en el repositorio:** `docs/GUIA_PRACTICA_LOGISTICA360.md`

Esta guía explica qué contiene el proyecto, por dónde empezar, qué ejecutar en local y en Microsoft Fabric y cómo comprobar los resultados. Las instrucciones se basan en los archivos distribuidos; la configuración y los permisos de cada entorno deben validarse durante su instalación.

> **Comprueba la versión antes de empezar.** Los ejemplos CSV, JSON y JSONL corresponden a la versión 2.1.0. La versión 2.0.0 contiene el recorrido CSV y el ciclo de PyTorch, pero no las entradas multiformato descritas aquí. El software, el manuscrito y el kit de Power BI tienen versiones independientes.

## Índice

1. [Qué vamos a construir](#1-qué-vamos-a-construir)
2. [Elegir por dónde empezar](#2-elegir-por-dónde-empezar)
3. [Conocer las carpetas del proyecto](#3-conocer-las-carpetas-del-proyecto)
4. [Entender los datos antes de ejecutarlos](#4-entender-los-datos-antes-de-ejecutarlos)
5. [Primera ejecución local](#5-primera-ejecución-local-empezar-con-pocos-registros)
6. [Procesar el histórico completo en local](#6-procesar-el-histórico-completo-en-local)
7. [Ejecutar el proyecto en Fabric](#7-ejecutar-el-proyecto-en-fabric)
8. [Comprender qué hace MERGE](#8-comprender-qué-hace-merge)
9. [Revisar los controles](#9-revisar-los-controles-después-de-cada-carga)
10. [Entrenar y utilizar PyTorch](#10-entrenar-y-utilizar-pytorch)
11. [Construir el informe de Power BI](#11-construir-el-informe-de-power-bi)
12. [Mantener y promover el proyecto](#12-mantener-el-proyecto-y-promoverlo-entre-entornos)
13. [Resolver problemas habituales](#13-resolver-los-problemas-más-habituales)

## 1. Qué vamos a construir

LOGISTICA360 representa una empresa ficticia que necesita organizar sus datos de clientes, pedidos, expediciones e incidencias para analizar su actividad y anticipar posibles retrasos.

El laboratorio reproduce el recorrido completo: recibir archivos, conservarlos, comprobar su calidad, actualizar las tablas de negocio y preparar información para Power BI y PyTorch.

| Etapa | Qué hace |
|---|---|
| Origen | Proporciona los archivos sintéticos de la empresa. |
| Landing | Conserva los archivos recibidos y permite comprobar su integridad. |
| Bronze | Registra los datos de origen y su procedencia. |
| Silver | Aplica tipos, controles de calidad y reglas para actualizar cada registro. |
| Gold | Construye las dimensiones y los hechos necesarios para analizar el negocio. |
| PyTorch | Aprende del histórico y estima el riesgo de retraso de expediciones elegibles. |
| Power BI | Presenta indicadores de actividad, servicio, riesgo y operación. |

Las tablas de control acompañan este recorrido: permiten conocer qué publicación se procesó, qué actividades finalizaron y qué efectos tuvieron sobre los datos.

## 2. Elegir por dónde empezar

La modalidad **local** utiliza Python y SQLite. Permite estudiar las reglas de negocio y reproducir ejemplos sin disponer de Microsoft Fabric. SQLite es una base de datos almacenada en un archivo del ordenador.

La modalidad **Fabric** utiliza notebooks PySpark, OneLake y tablas Delta. Permite ejecutar las transformaciones en el entorno de datos que desarrolla el libro.

| Si quieres… | Empieza por… |
|---|---|
| Entender el ejemplo con pocos registros | El ejemplo local multiformato pequeño. |
| Procesar el histórico CSV en tu ordenador | `scripts/run_local.py`. |
| Procesar CSV, JSON y JSONL en tu ordenador | `scripts/run_multiformat.py`. |
| Ejecutar el recorrido CSV en Fabric | `NB_999_Master_All`. |
| Ejecutar el recorrido multiformato en Fabric | `NB_110_Multiformat_Master`. |
| Entrenar y utilizar el modelo de retrasos | El apartado de PyTorch, después de preparar los datos. |
| Construir el informe | El kit complementario de Power BI. |

Para una primera lectura, completa el ejemplo pequeño, observa sus resultados y continúa después con el histórico.

## 3. Conocer las carpetas del proyecto

Descomprime el paquete y abre la carpeta `LOGISTICA360_PLATFORM`. Esta será la **raíz del proyecto**: desde ella se ejecutan los comandos locales de esta guía.

| Carpeta o archivo | Qué contiene y cuándo consultarlo |
|---|---|
| `README.md` | Presentación y principales puntos de entrada. Léelo primero. |
| `data/` | Archivos sintéticos, publicaciones iniciales, deltas y ejemplos. |
| `config/` | Configuraciones de ejemplo para local y Fabric. |
| `contracts/` | Reglas que describen la estructura y los formatos admitidos. |
| `lib/` | Código compartido que utilizan los programas y notebooks. |
| `scripts/` | Programas ejecutables y equivalentes Python de los notebooks. |
| `notebooks/` | Notebooks preparados para importar en Fabric. |
| `tests/` | Pruebas de las reglas y componentes del laboratorio. |
| `docs/` | Explicaciones de arquitectura, operación, formatos, rendimiento y despliegue. |
| `docs/prompts/` | Instrucciones para trabajar sobre el proyecto con asistentes de IA. |
| `artifacts/reference_model/` | Artefactos del modelo de referencia incluido en el paquete. |
| `powerbi/` | Orientaciones y medidas del proyecto base. |
| `fabric/` | Plano descriptivo de la orquestación. |
| `build/` | Directorio utilizado para salidas locales regenerables. |

Los archivos de `lib/` son dependencias compartidas. Ejecutar un notebook sin disponer de esas bibliotecas puede producir errores de importación.

## 4. Entender los datos antes de ejecutarlos

El origen contiene seis entidades:

| Entidad | Qué representa |
|---|---|
| `clients` | Clientes de la empresa. |
| `carriers` | Transportistas y características de su servicio. |
| `orders` | Cabeceras de pedidos. |
| `order_lines` | Productos, cantidades e importes de cada pedido. |
| `shipments` | Expediciones y fechas relacionadas con el transporte. |
| `incidents` | Incidencias operativas. |

Un pedido puede tener varias líneas y varias expediciones. Esta diferencia será importante al construir Power BI: una relación incorrecta podría multiplicar el importe de un pedido por su número de envíos.

El proyecto incluye una publicación inicial y diez publicaciones diarias posteriores. Las publicaciones diarias aportan registros nuevos y versiones posteriores de registros existentes.

Cada publicación incorpora un **manifiesto**: un archivo que describe qué datos forman parte de ella, sus conteos y sus comprobaciones de integridad. Los archivos y su manifiesto deben mantenerse coherentes.

### Los tres formatos

La ruta original utiliza CSV para las seis entidades. La ruta multiformato utiliza:

- **CSV** para clientes, transportistas, pedidos y líneas.
- **JSON paginado** para expediciones.
- **JSONL** para incidencias.

JSON permite representar objetos anidados. JSONL contiene un objeto JSON independiente por línea.

Las páginas JSON del laboratorio simulan respuestas de una API ya guardadas en archivos. Los archivos JSONL se procesan por lotes; su formato no activa automáticamente un servicio de streaming.

## 5. Primera ejecución local: empezar con pocos registros

Para la referencia local utiliza Python 3.11 o 3.12. Abre una terminal en la raíz del proyecto y comprueba la instalación:

```bash
python --version
```

Ejecuta el ejemplo pequeño:

```bash
python scripts/run_multiformat.py --config config/config.multiformat.small.local.json
```

Este ejemplo contiene dos pedidos, tres expediciones, una incidencia y sus referencias. Las salidas se guardan en:

```text
build/multiformat_small/
```

Abre también estos archivos de origen para relacionar lo recibido con lo procesado:

```text
data/examples/multiformat_small/shipments.page_001.json
data/examples/multiformat_small/incidents.events.jsonl
data/examples/multiformat_small/manifest.multiformat.json
```

Repite el mismo comando sin modificar los datos ni la configuración. Los checkpoints deben reconocer las actividades ya completadas y producir estados `SKIPPED` cuando corresponda.

Esta repetición permite comprobar que volver a ejecutar una publicación no debe duplicar sus datos.

## 6. Procesar el histórico completo en local

### Recorrido CSV

Primero valida el origen:

```bash
python scripts/validate_raw.py
```

Después ejecuta el recorrido:

```bash
python scripts/run_local.py
```

El programa procesa las publicaciones configuradas y utiliza esta base SQLite:

```text
build/logistica360_v2.db
```

Para ejecutar las pruebas de la lógica principal:

```bash
python -m unittest discover -s tests -p test_pipeline.py -v
```

### Recorrido CSV, JSON y JSONL

Valida los archivos del perfil mixto:

```bash
python scripts/validate_multiformat_data.py --include-scenarios
```

Ejecuta el histórico:

```bash
python scripts/run_multiformat.py
```

Este recorrido utiliza su propia base:

```text
build/multiformat/logistica360.db
```

Mantener ambas bases separadas permite comparar los recorridos. El cambio de formato de origen debe conservar el significado de los datos de negocio.

**Resultado que debes comprobar:** las publicaciones terminan, se generan tablas de las diferentes capas y quedan registrados los controles de ejecución. Las incidencias deliberadas de calidad deben quedar explicadas en los controles correspondientes.

## 7. Ejecutar el proyecto en Fabric

### Preparar los recursos

Crea un Workspace con capacidad de ejecución y un Lakehouse con esquemas habilitados. Adjunta ese Lakehouse como predeterminado a los notebooks.

Para comparar la ruta CSV con la multiformato, utiliza **Lakehouses separados**. Ambas rutas escriben tablas con los mismos nombres.

Sube todos los archivos Python de `lib/` a:

```text
Files/logistica360/lib/
```

Importa los notebooks de `notebooks/` y selecciona el Environment correspondiente. Fabric ya proporciona PySpark y Delta mediante su runtime; las dependencias adicionales de aprendizaje automático se preparan en el entorno de ML.

### Configurar el acceso a GitHub

Para el recorrido CSV, copia `config/config.fabric.example.json` a esta ubicación del Lakehouse:

```text
Files/logistica360/config/config.fabric.json
```

Completa los valores de tu instalación:

| Parámetro | Significado |
|---|---|
| `github_owner` | Usuario u organización propietaria del repositorio. |
| `github_repo` | Repositorio que contiene los archivos de datos. |
| `github_ref` | Rama o commit desde el que se leerán. |
| `key_vault_url` | Dirección de Azure Key Vault. |
| `github_secret_name` | Nombre del secreto que contiene la credencial de GitHub. |
| `export_paths` | Publicaciones que se procesarán, en orden. |
| `code_version` | Identificador del código utilizado; debe sustituirse por el SHA real de la entrega. |
| `release_version` | Versión publicada del software. |

Las rutas de `export_paths`, como `data/raw/initial`, se resuelven desde la raíz del repositorio de datos configurado. Conserva la estructura de carpetas del paquete.

La identidad de ejecución accede a Key Vault para recuperar la credencial de GitHub. Key Vault almacena esa credencial; no genera por sí mismo un token de GitHub.

La sincronización Git de Fabric y la lectura de datos desde GitHub cumplen funciones distintas: una gestiona definiciones de desarrollo y la otra obtiene archivos del origen.

### Ejecutar el recorrido CSV

| Orden | Notebook | Resultado esperado |
|---|---|---|
| 1 | `NB_00_Control_Init` | Esquemas y tablas de control disponibles. |
| 2 | `NB_00_GitHub_Connection` | Acceso al manifiesto comprobado. |
| 3 | `NB_999_Master_All` | Histórico y deltas procesados por Bronze, Silver y Gold. |

También existen maestros por capa:

- `NB_100_Master_Bronze`.
- `NB_200_Master_Silver`.
- `NB_300_Master_Gold`.

Estos permiten estudiar cada etapa. Si los utilizas por separado, procesa una publicación completa antes de comenzar la siguiente y conserva la misma revisión de origen entre capas mediante `SOURCE_COMMIT_SHA`. Ajusta `EXPORT_PATH` para seleccionar la misma publicación en las tres capas.

Los notebooks `NB_B…`, `NB_S…` y `NB_G…` permiten trabajar con entidades concretas. Su uso resulta útil para aprendizaje y diagnóstico.

### Ejecutar el recorrido multiformato

Copia `config/config.multiformat.fabric.example.json` a:

```text
Files/logistica360/config/config.multiformat.fabric.json
```

Completa sus parámetros y ejecuta:

```text
NB_110_Multiformat_Master
```

Con `EXPORT_PATH` vacío recorre las publicaciones configuradas. Si informas una ruta, procesa esa publicación.

Este notebook es una **entrada alternativa completa** para el perfil mixto. Su número no significa que deba ejecutarse después de `NB_100`.

## 8. Comprender qué hace MERGE

El proceso identifica cada registro mediante su clave de negocio y compara su versión y contenido con el destino.

| Situación | Tratamiento |
|---|---|
| La clave todavía no existe | Insertar el registro. |
| Llega una versión posterior con cambios de contenido | Actualizarlo. |
| Llega una versión posterior con el mismo contenido | Avanzar los metadatos de versión y conservar el contenido. |
| Llega una versión antigua | Clasificarla como antigua, o `stale`, sin reemplazar el estado más reciente. |
| Un registro no aparece en el archivo diario | Conservarlo en el destino. |

La ausencia en una publicación incremental no implica una eliminación. Cuando corresponda una baja lógica, debe expresarse según el contrato, por ejemplo mediante `is_active=False`.

Gold utiliza planes de claves afectadas para limitar el trabajo incremental. Estos planes se guardan antes de actualizar Silver y deben conservarse para permitir la recuperación del proceso.

## 9. Revisar los controles después de cada carga

Después de ejecutar, comprueba:

1. Que las actividades esperadas han terminado.
2. Que los rechazos están identificados y tienen explicación.
3. Que las inserciones, modificaciones y registros sin cambios son coherentes.
4. Que las siete tablas Gold corresponden al mismo lote y firma de ejecución.
5. Que repetir la publicación no genera duplicados.

| Concepto | Qué expresa |
|---|---|
| Registros recibidos | Filas leídas del origen. |
| Insertados | Nuevas claves incorporadas al destino. |
| Actualizados | Claves existentes cuyo contenido cambió. |
| Sin cambios | Registros que mantienen su contenido de negocio. |
| Antiguos | Versiones que no deben sustituir al estado actual. |
| Rechazados | Registros que incumplen las reglas aplicadas. |
| Total en destino | Estado de la tabla después del procesamiento. |

El total en destino no es un volumen que deba sumarse entre ejecuciones. Tampoco deben sumarse indiscriminadamente los éxitos de todos los reintentos. Las actualizaciones de metadatos se contabilizan aparte de las modificaciones de contenido; consulta `docs/OPERATIONS.md` para las ecuaciones de conciliación.

Configura una sola publicación en ejecución y un escritor por tabla. El parámetro `single_writer_ack` declara esa condición, pero no crea un bloqueo técnico.

## 10. Entrenar y utilizar PyTorch

El modelo estima el riesgo de retraso de expediciones ya despachadas. Aprende con expediciones históricas cuyo resultado se conoce.

| Etapa | Local | Fabric |
|---|---|---|
| Preparar variables | `prepare_features.py` | `NB_400_ML_Prepare` |
| Entrenar y evaluar | `train_pytorch.py` o `run_ml.py` | `NB_410_ML_Train` |
| Aprobar una candidata | `approve_model.py` | `NB_420_ML_Approve` |
| Generar predicciones | `predict_pytorch.py` | `NB_430_ML_Predict` |

Los programas locales de la tabla se encuentran en `scripts/`.

### Ejemplo local sobre el recorrido CSV

Después de procesar el histórico, instala las dependencias indicadas por el paquete. Utiliza preferentemente un entorno virtual dedicado al laboratorio:

```bash
python -m pip install -r requirements-ml.txt
python -m pip install torch==2.9.1 --index-url https://download.pytorch.org/whl/cpu
```

La versión indicada es la referencia contrastada del proyecto; para otros sistemas o runtimes debe revisarse su compatibilidad.

El histórico original termina con pendientes sin despacho registrado. Para demostrar una inferencia no vacía, aplica el escenario adicional:

```bash
python scripts/run_local.py --export-path data/raw/scenarios/dispatch_2026-10-21/export_001
```

Prepara las variables y entrena:

```bash
python scripts/run_ml.py --output build/model_candidate_001
```

Revisa las métricas, las gráficas y el manifiesto generado. Compara la red con el modelo sencillo incluido en la evaluación: utilizar una red neuronal no garantiza obtener una mejor decisión.

Si decides aceptar la candidata para el laboratorio, registra la aprobación:

```bash
python scripts/approve_model.py --model-dir build/model_candidate_001 --weights-sha256 HASH_REAL --reason "Aceptación del laboratorio sintético en DEV"
```

Sustituye `HASH_REAL` por el identificador de los pesos generado durante el entrenamiento.

Ejecuta la inferencia:

```bash
python scripts/predict_pytorch.py --model-dir build/model_candidate_001
```

La aprobación del laboratorio registra una decisión vinculada a los artefactos del modelo. La autorización y aceptación productivas requieren sus propios controles.

### Utilizar los datos del recorrido multiformato

Primero procesa su histórico y el escenario opcional en su propia base:

```bash
python scripts/run_multiformat.py
python scripts/run_multiformat.py --export-path data/raw/scenarios/dispatch_2026-10-21/export_001
```

Después indica expresamente las rutas al entrenar:

```bash
python scripts/run_ml.py --database build/multiformat/logistica360.db --features build/features_multiformat.csv --output build/model_multiformat_candidate_001
```

Revisa y aprueba esa candidata mediante `approve_model.py`, indicando su propia carpeta y hash. Finalmente, genera sus predicciones con las mismas rutas:

```bash
python scripts/predict_pytorch.py --database build/multiformat/logistica360.db --features build/features_multiformat.csv --model-dir build/model_multiformat_candidate_001
```

### Particularidades de Fabric

Informa `BATCH_ID` en preparación y predicción con el lote confirmado por Gold. Para el perfil mixto, selecciona su configuración en `NB_400` y `NB_430`. Conserva coherentes `FEATURES_PATH` y `MODEL_DIR` entre las entradas que los utilizan.

Spark prepara las variables de forma distribuida. Después se transfiere un conjunto acotado al controlador, donde PyTorch entrena en CPU. El límite predeterminado del proyecto es de 50.000 filas.

Las predicciones se guardan mediante `MERGE` en:

```text
gold.shipment_predictions
```

El escenario de despachos también debe atravesar Bronze, Silver y Gold en Fabric antes de preparar sus variables. No forma parte de la lista base de publicaciones.

Una vez aprobado el modelo, la ejecución diaria utiliza **preparación de variables e inferencia**. El entrenamiento y la aprobación se realizan cuando se evalúa una nueva candidata.

## 11. Construir el informe de Power BI

El kit complementario `LOGISTICA360_PowerBI_Kit_v1.0_2026-12-17.zip` contiene datos exportados, consultas Power Query, medidas DAX, relaciones y un plano de las páginas. Se distribuye por separado de la plataforma.

Para reproducirlo:

1. Descomprime el kit y crea un informe en Power BI Desktop.
2. Crea `pDataFolder` con el contenido de su archivo M y configura la ruta local de `data/`.
3. Crea la función `fxReadCsv`.
4. Crea una consulta independiente por cada archivo M de las tablas.
5. Comprueba los tipos y carga los datos. El parámetro y la función no se cargan como tablas del modelo.
6. Marca `dim_date` como tabla de fechas.
7. Crea las relaciones descritas en `relationships.csv`.
8. Añade individualmente las medidas de `dax/measures.dax`.
9. Aplica el tema y construye las páginas siguiendo `report_layout.json`.
10. Contrasta los resultados con `expected_kpi.json` y comprueba el efecto de los filtros.

`report_layout.json` describe el diseño; no es una definición PBIR importable. El kit original no contiene un PBIX/PBIP terminado.

Las exportaciones del kit son una fotografía del laboratorio. Conectar el informe a Fabric requiere configurar su origen y validar el refresco. Los KPI de referencia solo deben exigirse para el mismo conjunto, escenario y corte de datos del kit.

Las alertas del modelo representan riesgo estimado. No deben presentarse como retrasos confirmados.

### Asistencia de IA y MCP

Los archivos de `docs/prompts/` ayudan a proporcionar contexto a un asistente de programación. El kit incluye además `mcp/PROMPTS.md` y un ejemplo de configuración MCP.

Empieza solicitando un inventario del modelo, sus relaciones y medidas. Después encarga un cambio acotado, revisa las diferencias y comprueba los resultados en Power BI Desktop. La edición de medidas y del modelo semántico y la autoría de páginas y visuales pueden requerir herramientas diferentes. Los ejemplos no configuran automáticamente un servidor MCP ni acreditan una conexión a tu entorno.

## 12. Mantener el proyecto y promoverlo entre entornos

Los documentos `docs/DEPLOYMENT.md` y `docs/OPERATIONS.md` explican el paso de desarrollo a operación.

El recorrido previsto es:

**Desarrollar y probar en DEV → validar en PRE → promover a PRO.**

Antes de cada promoción deben revisarse las referencias del Lakehouse, las conexiones, las identidades, el Environment y los parámetros del destino.

Los archivos de CI incluidos, `.github/workflows/ci.yml` y `azure-pipelines.yml`, ejecutan comprobaciones locales. El plano `fabric/pipeline_blueprint.json` describe la orquestación, pero no es un pipeline listo para importar mediante la API REST.

Los datos, secretos y pesos del modelo necesitan su procedimiento de distribución. Promover definiciones no transporta automáticamente todo el estado operativo.

### Documentación para continuar

| Necesidad | Documento dentro del proyecto |
|---|---|
| Comprender la arquitectura | `docs/ARCHITECTURE.md` |
| Revisar el modelo de datos | `docs/DATA_MODEL.md` |
| Entender el incremental | `docs/INCREMENTAL_MERGE.md` |
| Instalar en Fabric | `docs/FABRIC.md` |
| Trabajar con los tres formatos | `docs/JSON_AND_JSONL.md` |
| Estudiar el modelo de retrasos | `docs/PYTORCH.md` |
| Entender el escenario de despachos | `docs/ML_DISPATCH_SCENARIO.md` |
| Revisar pruebas y evidencias | `docs/VALIDATION.md` y `docs/VALIDATION_MULTIFORMAT.md` |
| Medir y mejorar rendimiento | `docs/PERFORMANCE.md` |
| Migrar versiones | `docs/MIGRATION.md` |
| Consultar cambios de la entrega | `CHANGELOG.md` |

## 13. Resolver los problemas más habituales

| Problema | Primera comprobación |
|---|---|
| Python no encuentra un archivo | Ejecutar desde la raíz y revisar la ruta configurada. |
| Un notebook no encuentra un módulo | Comprobar que todos los `.py` de `lib/` están en la ubicación esperada. |
| GitHub devuelve 401 o 403 | Revisar credencial, permisos, caducidad e identidad de ejecución. |
| El proceso detecta un hash diferente | Comparar el archivo con su manifiesto y la revisión fijada. |
| El lote termina parcialmente | Revisar qué tablas se confirmaron antes de repetirlo. |
| PyTorch no genera predicciones | Comprobar que existen pendientes despachadas y un modelo aprobado. |
| Power BI multiplica importes | Revisar el grano y las relaciones entre tablas. |
| Una actualización cambia el comportamiento | Registrar versiones y repetir las comprobaciones del recorrido afectado. |

El manuscrito, el software, el modelo y el informe tienen versiones independientes. Para reproducir el laboratorio, conserva sus identificadores y el corte de datos utilizado.

Las instrucciones pueden requerir ajustes por cambios de versión, interfaz, dependencias, permisos o conectividad. Un mensaje de ejecución correcta debe acompañarse de comprobaciones de datos y de resultados antes de considerar aceptado el recorrido.
