# Corrección v1.0.1

Se añade `LOGISTICA360.Report/definition/version.json`, omitido en v1.0. Corrige el archivo ausente identificado por el mensaje «Cannot find file version.json». Extraiga este ZIP en una carpeta nueva, sin mezclarlo con la anterior, y ejecute Abrir_Informe.cmd.

La versión del paquete es 1.0.1; el valor 2.0.0 de version.json identifica el formato PBIR, no la versión del proyecto. Los datos, medidas y visuales se conservan. Se comprueba expresamente la presencia de los archivos obligatorios del informe y las referencias entre carpetas.

La apertura y actualización completas siguen pendientes de aceptación en Power BI Desktop. Esta corrección no se presenta como un PBIX probado.

---

# LOGISTICA360 — Informe Power BI v1.0.1

Proyecto editable PBIP generado a partir del kit v1.0 del 17/12/2026. **No es un PBIX y todavía no se ha abierto ni validado en Power BI Desktop.** Incluye definiciones de modelo, informe PBIR y CSV; la caché del motor se crea al actualizar en Desktop.

## Abrir y obtener el PBIX
1. Extraiga TODO el ZIP en una carpeta local de Windows; conserve las carpetas y los archivos juntos.
2. Instale o utilice Power BI Desktop compatible con proyectos PBIP y el formato PBIR. Si su versión exige habilitarlos, vaya a Archivo > Opciones y configuración > Opciones > Características de versión preliminar; habilite las opciones de proyectos e informe mejorado que correspondan y reinicie Desktop.
3. Con Desktop cerrado, ejecute `Abrir_Informe.cmd`. Su script de PowerShell solo modifica el parámetro pDataFolder de ESTE proyecto y abre el archivo PBIP. No instala nada, no cambia políticas persistentes, no publica ni se conecta a servicios externos.
4. Si su organización bloquea scripts, abra LOGISTICA360.pbip directamente; en Transformar datos > Administrar parámetros establezca pDataFolder a la ruta absoluta de la carpeta data incluida. No incluya una barra final. No modifique las consultas de cada tabla.
5. Pulse Actualizar y, si Desktop lo solicita, Aplicar cambios. Autorice únicamente la lectura de la carpeta local. La primera apertura no incluye datos procesados.
6. Revise las tres páginas, las relaciones y los totales indicados abajo. Importe theme.json desde Ver > Temas > Examinar temas si desea la paleta del libro.
7. Solo después de validar: Archivo > Guardar como > archivo de Power BI (.pbix). Conserve además el proyecto PBIP para controlar el código fuente.

## Páginas y filtros
- Actividad y servicio: cinco tarjetas, filtros de segmento, transportista y mes; importe mensual y expediciones por estado. El transportista filtra envíos y riesgo, NO el importe de líneas; producto no filtra envíos. No hay uniones directas entre hechos.
- Riesgo de retraso: pendientes puntuadas, alertas, proporción y riesgo medio; tabla descendente y filtros de transportista, alerta y modelo. Probabilidad 0–1 con formato porcentual. Son predicciones sintéticas de laboratorio, no retrasos confirmados.
- Operación y calidad: último estado, Data Health e historial. Los filtros batch_id y layer de audit_attempts afectan SOLO al historial. Las tablas control_latest y data_health muestran el corte completo independientemente del lote elegido; sus tarjetas no se suman al historial.

## Aceptación sin filtros
Clientes 1.050; pedidos con líneas válidas 10.999; líneas 27.572; expediciones 13.215; entregadas 12.483; a tiempo 8.385; tarde 4.098; pendientes 732; puntualidad 67,17 %; importe 27.759.319,70 EUR; incidencias 1.939; pendientes puntuadas 732; alertas 482. Silver tiene 11.000 pedidos, pero un pedido no tiene ninguna línea válida por el rechazo deliberado. Se conserva esa diferencia.
La fecha activa de líneas es pedido; la de envíos y riesgo es despacho; la de incidencias es incidente. Un mismo filtro mensual no representa el mismo acontecimiento en todos los hechos.

## Controles antes de usarlo en el libro
- Cambiar filtros y volver a limpiar todos. Probar un periodo sin entregas: la puntualidad debe quedar vacía.
- Revisar que la tabla de riesgo tenga una fila por expedición y que sus probabilidades se representen correctamente.
- Comparar sumas y recuentos con expected_kpi.json; validar DAX en el motor real y comprobar visualmente todos los objetos.
- Revisar el tema y ajustar anchuras de columnas si Desktop cambia el diseño con la versión instalada.
- Exportar capturas del informe real después de actualizar; no presentar el prototipo del kit como captura del PBIX.

## Validación efectuada y límites
El fichero VALIDACION.json registra comprobaciones locales de datos, referencias y esquemas JSON de PBIR. Estas pruebas no ejecutan Power Query, DAX ni el motor visual de Power BI. Falta la aceptación en Desktop y el guardado real del PBIX. Los scripts de apertura para Windows tampoco se han ejecutado en este entorno Linux.
Los datos de control son una instantánea del laboratorio; sus fechas no constituyen una ejecución real de Fabric. No se han creado conexiones, gateways, permisos, RLS ni actualizaciones programadas.

## Fuentes oficiales
- https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview
- https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report
- https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-dataset
