# Informe y asistencia MCP

No se incluye un PBIX/PBIP desplegado. Crea el modelo semántico con las cuatro dimensiones y tres hechos de Gold, más una vista de predicciones vigentes con una fila por expedición. Filtra hechos con dimensiones compartidas; evita relaciones directas entre hechos para sumar dinero.

Importa las medidas de `measures.dax` adaptando nombres del modelo. `line_amount` es el nombre físico del importe de pedidos en este paquete. Las fechas del informe deben declarar su rol y zona de negocio.

Para MCP empieza por lectura: pide inventario de tablas, relaciones y medidas. Después solicita una modificación acotada, diff y consulta DAX de comprobación. El servidor de autoría del modelo ayuda con medidas y diagnóstico; PBIP/PBIR y las herramientas de autoría complementarias gestionan páginas y visuales. Un cambio que compila necesita contraste con Gold, filtros y revisión visual.

Caso manual: 100 expediciones, 80 entregadas y 72 a tiempo → 90 %. Las 20 pendientes quedan fuera del denominador. Comprueba total, mes, transportista y filtro sin entregas. Si existen SLA de horas laborables, requieren calendario y definición propia: no son automáticamente la misma medida de puntualidad.

Verifica permisos y capacidades en la documentación vigente:
https://learn.microsoft.com/en-us/power-bi/developer/mcp/power-bi-authoring-mcp
