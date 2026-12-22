# Escenario opcional de despachos para ML

El corte original del 20 de octubre tiene 732 pendientes, todas PLANNED y sin dispatch_at. El objetivo del modelo es predecir al despacho; por ello cero puntuaciones elegibles es el resultado correcto sobre esos datos.

Para mostrar una inferencia no vacía se añade una publicación separada: `data/raw/scenarios/dispatch_2026-10-21/export_001`. Contiene 732 versiones de expediciones, cinco CSV con cabecera y cero filas y su manifiesto. No incorpora pedidos, clientes, transportistas o importes nuevos y no inventa entregas.

La regla se limita al generador ficticio: despacho = created_at + un día, cuando esa fecha ya cabe en el corte. Estado IN_TRANSIT, actual_delivery_at vacío y updated_at=20/10/2026 23:00 Madrid. No uses esta regla para reparar una fecha desconocida de una empresa real.

```bash
python scripts/run_local.py
python scripts/run_local.py --export-path data/raw/scenarios/dispatch_2026-10-21/export_001
python scripts/validate_raw.py --include-scenarios --report build/raw_with_scenario.json
python scripts/prepare_features.py --output build/features_inference.csv
```

La configuración base y los tests históricos siguen recorriendo únicamente once publicaciones y 66 CSV. Con el escenario la validación opcional recorre doce publicaciones y 72 CSV. Las claves y los importes finales no cambian; cambian estado/fecha de salida y la elegibilidad predictiva.

El modelo de referencia se entrenó en el conjunto temporal original. Puede puntuar este corte posterior con el mismo contrato de variables, conservando identidades de modelo y datos por separado. Su recibo de aprobación sigue siendo una decisión explícita del laboratorio, no una promoción productiva.

Para regenerar el escenario sin tocarlo, ejecuta `python scripts/generate_dispatch_scenario.py --output build/dispatch_reproduced` y compara los bytes. El comando requiere una carpeta vacía.
