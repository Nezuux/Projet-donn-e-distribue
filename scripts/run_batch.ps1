$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot\..
python src/lakehouse_batch.py --source donnees_brutes --lakehouse data/lakehouse --output benchmarks/batch.json
