$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot\..
python src/generer_donnees_projet.py --echelle 0.1 --sortie donnees_brutes
