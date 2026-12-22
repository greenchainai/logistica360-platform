$ErrorActionPreference = 'Stop'
$root = $PSScriptRoot
$modelPath = Join-Path $root 'LOGISTICA360.SemanticModel\model.bim'
$model = Get-Content -LiteralPath $modelPath -Raw -Encoding UTF8 | ConvertFrom-Json
$dataFolder = Join-Path $root 'data'
$expr = $model.model.expressions | Where-Object { $_.name -eq 'pDataFolder' }
$expr.expression = '"' + $dataFolder.Replace('"','""') + '" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
$json = $model | ConvertTo-Json -Depth 100
[IO.File]::WriteAllText($modelPath, $json, (New-Object Text.UTF8Encoding($false)))
Write-Host 'Ruta de datos configurada:' $dataFolder
Write-Host 'Abra LOGISTICA360.pbip en Power BI Desktop y pulse Actualizar.'
