# Git y promoción DEV → PRE → PRO

Repositorios propuestos: `logistica360-data` para publicaciones sintéticas y `logistica360-platform` para código, contratos, notebooks, configuración de ejemplo y tests. GitHub o Azure Repos son proveedores alternativos del mismo control Git.

1. Desarrolla en rama y abre revisión con prueba que reproduzca el defecto.
2. Ejecuta CI local: contratos/CSV, pruebas de lógica, notebooks sin salidas, tests ML CPU y formato. Los tests Spark son una comprobación adicional con Java y Delta.
3. Integra el candidato y sincroniza DEV con su SHA. Sube o empaqueta la biblioteca completa; sincronizar una carpeta Git no garantiza que un import Python quede instalado en la sesión.
4. Promueve definiciones soportadas a PRE mediante un Deployment Pipeline asociado a tres workspaces. Resuelve Lakehouse, Environment, conexiones, identidades y parámetros del destino.
5. Reproduce el mismo corte y casos adversos en PRE. Registra SHA declarado, hash efectivo de módulos, configuración, runtime, versiones Delta y resultados.
6. Promueve el contenido aceptado de PRE a PRO. Si main avanzó, esa versión nueva necesita otro recorrido. Comprueba referencias y prueba de humo con la identidad programada antes de activar la programación.

Filas Delta, CSV, secretos, permisos, ejecuciones MLflow y versiones del modelo requieren su propio procedimiento: una promoción de definiciones no transporta todo el estado operativo. Los pesos aprobados conservan su hash y su aceptación por destino.

`.github/workflows/ci.yml` y `azure-pipelines.yml` ejecutan comprobaciones locales. No despliegan a Fabric ni contienen credenciales. `fabric/pipeline_blueprint.json` describe actividades y parámetros; no es un archivo importable en el REST API de Fabric. Debes crear las definiciones soportadas en tu tenant y validarlas.

## Fuentes

- https://learn.microsoft.com/en-us/fabric/cicd/manage-deployment
- https://learn.microsoft.com/en-us/fabric/cicd/deployment-pipelines/get-started-with-deployment-pipelines
- https://learn.microsoft.com/en-us/fabric/data-engineering/environment-git-and-deployment-pipeline
