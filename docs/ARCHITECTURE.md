# Arquitectura y fronteras

```mermaid
flowchart TB
  subgraph Origen
    O["On-premise: exportador Python"] --> G["GitHub: CSV y manifiesto por commit"]
  end
  subgraph Fabric
    L["Landing: bytes verificados"] --> B["Bronze: recepción"]
    B --> S["Silver: estado válido"]
    S --> D["Gold: cuatro dimensiones y tres hechos"]
  end
  G --> L
  K["Key Vault: credencial de lectura"] -.-> L
  D --> P["Power BI: modelo e informe"]
  S --> F["Variables al despacho"]
  F --> M["PyTorch: candidata evaluada"]
  M --> A["Aprobación de artefacto"]
  A --> I["Inferencia: MERGE de predicciones"]
  I --> P
  C["Control: intentos, rechazos, corte y salud"] -.-> S
  C -.-> D
```

Key Vault entrega una credencial GitHub previamente almacenada. La identidad Entra autoriza su lectura; GitHub verifica su propia credencial. El publicador on-premise utiliza otra identidad con escritura.

| Entidad | Clave de negocio | Referencias |
|---|---|---|
| clients | client_id | — |
| carriers | carrier_id | — |
| orders | order_id | clients |
| order_lines | order_id + line_number | orders |
| shipments | shipment_id | orders y carriers |
| incidents | incident_id | shipments |

No existe una séptima entidad raw de productos. `dim_product` se deriva de líneas. Los tres hechos tienen granos independientes; no se unen líneas y expediciones para sumar importe. El nombre compatible `line_amount` representa importe de pedidos, no facturación contable.

Las relaciones Delta se validan en el proceso; no se convierten en claves foráneas físicas por aparecer en un diagrama. El esquema `control` contiene las cinco tablas de operación del contrato Python. Las predicciones son una salida adicional, posterior a la aceptación del corte dimensional.

El detalle de claves, granos y relaciones aparece en [DATA_MODEL.md](DATA_MODEL.md). El proceso de cambios y recuperación se representa en [INCREMENTAL_MERGE.md](INCREMENTAL_MERGE.md).

## Extensión 2.1

[JSON_AND_JSONL.md](JSON_AND_JSONL.md) describe la ruta alternativa de cuatro CSV, expediciones JSON e incidencias JSONL. Reutiliza el mismo modelo y necesita otro Lakehouse de demostración para evitar mezclar recorridos.
