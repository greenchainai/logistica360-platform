# Validación de la ampliación 2.1

Fecha: 13 de diciembre de 2026. La [evidencia estructurada](validation/v2_1_review_report.json) corresponde al paquete 2.1. La [validación de la base 2.0](VALIDATION.md) se conserva como historial.

| Comprobación | Resultado ejecutado |
|---|---|
| Regresión local | 38 pruebas correctas; cinco Spark omitidas en esa ejecución |
| Spark/Delta del núcleo | Tres pruebas correctas, ejecutadas después por separado |
| Lectores JSON/JSONL PySpark | Dos pruebas correctas, ejecutadas por separado |
| Total de casos únicos comprobados | **43 correctos** |
| Recorrido completo Spark con tres formatos | PASS: seis Bronze, seis Silver y siete Gold |
| Segundo lote nativo | Cambio de cliente de un pedido; las siete salidas incrementales coinciden con la referencia completa |
| Comparación local de todo el histórico | Seis Silver y siete Gold idénticos entre CSV y ruta mixta; también sus hashes de contenido |
| Repetición local | Todos los checkpoints SKIPPED; sin cambios de negocio |
| Ejemplo pequeño | Ejecución correcta en SQLite nuevo |
| Conservación del origen anterior | 72 CSV y doce manifiestos byte a byte; incluye el escenario opcional |
| Datos añadidos al raw | 16 páginas JSON, doce JSONL y doce manifiestos mixtos |
| Sintaxis y notebooks | 62 Python válidos y 30 notebooks sin salidas, con AST equivalente |

Los 43 casos son la unión de las ejecuciones, no 43 éxitos de la primera orden: `unittest discover` encontró 43, pasó 38 y omitió cinco Spark; esas cinco pasaron en las dos ejecuciones posteriores.

## Qué cubren los casos nuevos

Verificación de SHA-256 por página, paginación incompleta, rutas no seguras, versión de sobre desconocida, claves JSON repetidas, constantes no JSON, objetos anidados, null, JSONL vacío, conservación en Landing, procedencia por archivo, contabilidad, integridad antes de checkpoint y equivalencia con todos los CSV de las doce publicaciones.

La comparación completa de motores locales recorre histórico y diez deltas. El escenario opcional se valida también por proyección canónica y los lectores Spark comprueban sus 732 expediciones y su JSONL vacío. Los conteos de filas de origen incluyen versiones repetidas entre publicaciones; no representan entidades distintas.

## Evidencias

- [Regresión local](validation/v2_1_local_tests.txt)
- [Pruebas Spark del núcleo](validation/v2_1_spark_core_tests.txt)
- [Lectores JSON/JSONL](validation/v2_1_spark_json_tests.txt)
- [Informe del recorrido nativo](validation/v2_1_spark_smoke_report.json) y [log](validation/v2_1_spark_smoke.txt)
- [Validación de los datos mixtos](validation/multiformat_data.json)

La prueba nativa usa Spark 4.0.1 y Delta 4.0.0 locales, con límite de una fila para lecturas pequeñas de control. Las entidades se mantienen en DataFrames. El tiempo del fixture no dimensiona una capacidad Fabric ni compara velocidades de formatos.

## Límites

No se ha ejecutado esta ampliación dentro de Microsoft Fabric ni autenticado contra servicios reales. La conexión GitHub, los permisos, importación de notebooks, orquestación, promoción y ciclo ML de la ruta mixta necesitan aceptación en el tenant. La candidata PyTorch incluida es la referencia CPU de 2.0; la extensión no afirma haber reentrenado ni promovido otro modelo.

Spark no garantiza los mismos rechazos de ambigüedad sintáctica que el validador local. La validación previa del publicador/CI forma parte del contrato. CSV y ruta mixta requieren destinos separados, como explica [JSON_AND_JSONL.md](JSON_AND_JSONL.md).
