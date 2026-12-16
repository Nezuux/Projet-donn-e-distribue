$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot\..
python src/generer_donnees_projet.py --flux --cible kafka --serveur localhost:9092 --echelle 0.1 --debit 100 --duree 300 --scenario mix
