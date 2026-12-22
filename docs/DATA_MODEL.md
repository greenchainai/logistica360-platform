# Modelo de datos y granos

## Entidades recibidas

```mermaid
erDiagram
    CLIENTS ||--o{ ORDERS : solicita
    ORDERS ||--o{ ORDER_LINES : contiene
    ORDERS ||--o{ SHIPMENTS : origina
    CARRIERS ||--o{ SHIPMENTS : transporta
    SHIPMENTS ||--o{ INCIDENTS : registra
    CLIENTS {
      string client_id PK
      string client_name
      boolean is_active
      datetime updated_at
    }
    ORDERS {
      string order_id PK
      string client_id FK
      date order_date
      datetime updated_at
    }
    ORDER_LINES {
      string order_id PK,FK
      int line_number PK
      string product_code
      int quantity
      decimal unit_price
      datetime updated_at
    }
    CARRIERS {
      string carrier_id PK
      string service_level
      datetime updated_at
    }
    SHIPMENTS {
      string shipment_id PK
      string order_id FK
      string carrier_id FK
      datetime dispatch_at
      datetime planned_delivery_at
      datetime actual_delivery_at
      datetime updated_at
    }
    INCIDENTS {
      string incident_id PK
      string shipment_id FK
      datetime incident_at
      datetime updated_at
    }
```

El diagrama resume atributos; [data_dictionary.json](data_dictionary.json) y [el contrato](../contracts/data_contract.json) enumeran las columnas reales. PK/FK expresan reglas lógicas verificadas por el proceso; Delta no impone automáticamente esas relaciones. La clave de línea es compuesta.

## Salidas dimensionales

| Tabla | Grano y clave | Origen |
|---|---|---|
| dim_client | Un cliente; client_id | clients |
| dim_carrier | Un transportista; carrier_id | carriers |
| dim_product | Un código; product_code | Atributos más recientes de order_lines |
| dim_date | Un día comercial; date_key | Calendario parametrizado |
| fact_order_line | Una línea; order_id + line_number | Líneas y pedido |
| fact_shipment | Una expedición; shipment_id | Expedición y pedido |
| fact_incident | Una incidencia; incident_id | Incidencia, expedición y pedido |
| shipment_predictions | Expedición, modelo, instante y contrato de variables | Inferencia posterior al cierre Gold |

No se crean claves sustitutas para fingir SCD2. Las dimensiones de este laboratorio mantienen el estado actual por clave natural. Un análisis histórico de cambios de segmento o transportista necesita otra política de vigencia.

Las fechas tienen roles distintos: pedido, entrega solicitada, despacho, entrega prevista, entrega real e incidencia. En Power BI define qué relación está activa y usa medidas apropiadas para otros roles. Spark convierte el raw Madrid a UTC y genera claves de día comercial Madrid.

`line_amount = round(quantity * unit_price * (1 - discount_pct / 100), 2)`. Se suma después del redondeo por línea. No se suman pedidos tras unir directamente líneas con expediciones: ambas son relaciones uno a muchos con granos distintos. Las divisas deben filtrarse o convertirse según una política explícita antes de sumar.

El hash de negocio excluye versiones y procedencia técnica. Consulta [INCREMENTAL_MERGE.md](INCREMENTAL_MERGE.md) para el alcance de cada cambio y [OPERATIONS.md](OPERATIONS.md) para reconciliar contadores.

## Representación de origen en 2.1

La ruta alternativa recibe shipments como JSON e incidents como eventos JSONL, conservando las claves shipment_id e incident_id. Un sobre de evento no crea una entidad nueva ni cambia el grano. Consulta [JSON_AND_JSONL.md](JSON_AND_JSONL.md).
