# PyTorch: localizar y reproducir los programas

| Programa | Función |
|---|---|
| `scripts/prepare_features.py` | SQLite Silver → CSV acotado y manifiesto de variables |
| `scripts/train_pytorch.py` | Entrenar, seleccionar época y umbral, evaluar y guardar |
| `scripts/run_ml.py` | Preparar y entrenar una candidata |
| `scripts/approve_model.py` | Vincular una decisión al hash exacto de pesos y manifiesto |
| `scripts/predict_pytorch.py` | Verificar aprobación y aplicar upsert a predicciones locales |
| `lib/ml_features.py` | Variables con expresiones PySpark |
| `lib/ml_fabric.py` | Puente entre el corte Fabric, CPU y MERGE Gold |
| `scripts/NB_400...NB_430` | Entradas Fabric, también disponibles como notebooks |

El README contiene los comandos completos de instalación y ejecución. `torch==2.9.1+cpu` es la versión contrastada en esta revisión; no se presenta como la última versión disponible. Para otro SO o runtime revisa el selector oficial. `requirements-ml.lock.txt` registra las versiones observadas en la prueba local, no un lock universal para cualquier sistema.

## Procedimiento

1. Usa siete variables disponibles al despacho: logaritmos de distancia, peso y coste declarado; plazo en horas; seno/coseno del día comercial; indicador EXPRESS. Nunca uses fecha real, estado final o incidencias posteriores como entrada.
2. Separa por tiempo y comprueba que ningún pedido cruza conjuntos. Mantén siete días entre ventanas. Solo admite etiquetas conocidas antes del corte correspondiente. `CUTS` fija los límites UTC.
3. Ajusta media y desviación solo en entrenamiento. Red CPU 7→16→8→1; ReLU en capas ocultas; BCEWithLogitsLoss recibe logits. Sigmoid solo produce probabilidades durante evaluación/inferencia.
4. Selecciona época y umbral con validación. El coste didáctico es `3*FN + FP`. Evalúa prueba después de fijarlos. La regresión logística utiliza el mismo conjunto y selecciona su propio umbral en validación.
5. Conserva `weights.pt`, manifiesto, métricas, versiones, orden de variables y normalización. La recarga debe reproducir probabilidades dentro de tolerancia. Las curvas y la matriz se generan de la ejecución real.
6. Aprobar requiere revisar utilidad, coste, población y límites. `approval.json` es un recibo de laboratorio ligado a hashes; no es firma criptográfica de un aprobador ni un sistema corporativo de permisos. En PRO aplica identidad, autorización y registro empresarial.
7. Puntúa solo pendientes ya despachadas. La clave lógica contiene expedición, versión de modelo, instante y versión de variables. Scored_at y run_id no generan modificaciones si el contenido coincide. Un conjunto vacío es válido y conserva el esquema.

## Reproducibilidad y límites temporales

El generador mantiene distancia, peso, coste y servicio estables desde el despacho. Esa hipótesis permite preparar los ejemplos desde Silver actual. En una fuente real, conserva snapshots de variables y de disponibilidad: una corrección futura no puede reemplazar retrospectivamente el conocimiento al predecir. Los timestamps sintéticos ambiguos se interpretan con `fold=0` en la referencia local; no traslades esa convención a producción sin contrato.

Las cifras de `artifacts/reference_model/manifest.json` proceden de esta ejecución CPU. No copies automáticamente las métricas históricas del libro a una red nueva. La aprobación productiva y la evaluación comercial siguen pendientes.

MLflow es opcional: usa `scripts/register_mlflow.py` con un tracking URI propio. Registra una candidata; no actualiza alias productivos ni despliega pesos entre entornos.

## Fuentes

- https://pytorch.org/get-started/previous-versions/
- https://docs.pytorch.org/tutorials/beginner/basics/quickstart_tutorial.html
- https://docs.pytorch.org/docs/stable/generated/torch.nn.BCEWithLogitsLoss.html
- https://docs.pytorch.org/tutorials/beginner/saving_loading_models.html

## Lectura del resultado de referencia

La candidata obtiene AUC 0,6364 y coste 1.357 frente a AUC 0,6266 y coste 1.339 de la regresión logística. Una mejora de ordenación no garantiza mejor decisión al umbral elegido. Con ese coste, la baseline es preferible en esta prueba. Consulta [VALIDATION.md](VALIDATION.md) antes de interpretar el ejemplo como una promoción de la red.
