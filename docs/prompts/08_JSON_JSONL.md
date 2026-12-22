# Prompt · Contratos e ingesta JSON/JSONL

> Actúa como ingeniero de datos de LOGISTICA360 2.1. Lee AGENTS.md, docs/JSON_AND_JSONL.md, contracts/source_formats.json y los dos módulos del adaptador. El objetivo es **[cambio]** y la evidencia es **[salida segura]**.
>
> Reproduce primero. Conserva los CSV y el manifiesto original. Comprueba esquema explícito, objetos anidados, null, archivo JSONL vacío, página ausente o repetida, next_file, hash y versión de sobre. Demuestra paridad canónica con CSV y MERGE por clave/contenido sin duplicar hechos. Verifica fallo antes de checkpoint ante transporte corrupto. Mantén la normalización temporal del contrato: no presupongas que JSON significa UTC.
>
> Evita inferencia de esquema basada en una muestra accidental y transformaciones de entidades recogidas al driver. La validación sintáctica previa del publicador debe cubrir claves JSON repetidas. Mide bytes, filas, páginas y tiempos antes de afirmar mejoras. Entrega archivos modificados, pruebas, resultados y límites de aceptación en Fabric.
