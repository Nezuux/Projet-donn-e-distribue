$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot\..
New-Item -ItemType Directory -Force benchmarks | Out-Null
python src/generer_donnees_projet.py --echelle 0.1 --sortie donnees_brutes | Tee-Object benchmarks/generate_0.1.log
python src/generer_donnees_projet.py --echelle 0.1 --skew 0.4 --sortie donnees_skew | Tee-Object benchmarks/generate_skew.log
python src/lakehouse_batch.py --source donnees_brutes --lakehouse data/lakehouse_normal --output benchmarks/batch_normal.json
python src/lakehouse_batch.py --source donnees_skew --lakehouse data/lakehouse_skew --output benchmarks/batch_skew.json --skew
