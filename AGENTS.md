# LOGISTICA360 · Instrucciones de trabajo

Proyecto ficticio para un libro técnico. Antes de editar, lee README.md, docs/ARCHITECTURE.md y docs/VALIDATION.md. Trabaja sobre la versión 2.1.0 y registra decisiones en docs/DECISIONS.md.

## Invariantes

- No introducir nombres, datos, credenciales o identificadores de clientes/proyectos reales.
- No corregir silenciosamente los CSV: las anomalías deliberadas son parte de la prueba. Valida hashes y conserva su procedencia.
- No usar updated_at, run_id o procedencia en el hash de contenido de negocio. Sí usar updated_at para ordenar versiones y avanzar metadata.
- No borrar por ausencia en un delta ni unir hechos para sumar importes.
- Mantener un escritor por tabla; no prometer atomicidad entre tablas/control.
- No importar entidades completas al driver en la ruta Fabric. La transferencia ML debe ser explícita, contada y acotada.
- No introducir variables posteriores al despacho ni seleccionar hiperparámetros con prueba.
- Cambios de código, datos, modelo y configuración tienen identidades distintas. Conserva las cuatro.

## Comandos

`python scripts/validate_raw.py`
`python -m unittest discover -s tests -p test_pipeline.py -v`
`python -m unittest discover -s tests -p test_ml.py -v` (requiere dependencias CPU)
`LOGISTICA_SPARK_TESTS=1 python -m unittest discover -s tests -p test_fabric.py -v` (requiere Java, Spark y Delta)
`python -m black --check lib scripts tests`

## Entrega de un cambio

Devuelve problema reproducible, causa, archivos modificados, pruebas ejecutadas con resultados, límites de verificación y efecto esperado sobre rendimiento. Diferencia observación de hipótesis. No inventes métricas ni una ejecución Fabric que no haya ocurrido. Mantén sincronizados scripts/notebooks y actualiza la documentación relevante. Los prompts de docs/prompts son encargos acotados; no requieren delegación automática.

## Fuentes semiestructuradas

Lee docs/JSON_AND_JSONL.md antes de modificar el adaptador. Mantén los CSV y manifiestos originales. La ruta mixta es alternativa y usa un destino separado. Valida claves JSON repetidas en el publicador/CI, paginación y hashes antes de confirmar el lote. Añadir un formato no autoriza a duplicar hechos ni crear una séptima entidad sin contrato.
