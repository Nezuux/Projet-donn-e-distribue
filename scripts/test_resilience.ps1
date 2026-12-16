$ErrorActionPreference = "Stop"
Set-Location "$PSScriptRoot\.."
$compose = @("compose", "-p", "ecommerce-resilience", "-f", "docker-compose.resilience.yml")

function Invoke-Sql([string]$query) {
    $result = & docker @compose exec -T crdb1 cockroach sql --insecure --host=crdb1:26257 --format=tsv --execute $query
    if ($LASTEXITCODE -ne 0) { throw "Echec de la requete SQL : $query" }
    return @($result)
}

$id = [guid]::NewGuid().ToString("N")
Invoke-Sql "CREATE DATABASE IF NOT EXISTS resilience_ecommerce; CREATE TABLE IF NOT EXISTS resilience_ecommerce.public.essais (id STRING PRIMARY KEY, phase STRING NOT NULL);" | Out-Null
$replicas = Invoke-Sql "SELECT min(array_length(voting_replicas, 1)) FROM [SHOW RANGES FROM TABLE resilience_ecommerce.public.essais WITH DETAILS];"
if ([int]$replicas[-1] -lt 3) { throw "Les trois replicas votants ne sont pas encore prets." }

Invoke-Sql "INSERT INTO resilience_ecommerce.public.essais VALUES ('$id-avant', 'avant');" | Out-Null
$stopped = $false
try {
    & docker @compose stop crdb3
    if ($LASTEXITCODE -ne 0) { throw "Impossible d'arreter le noeud crdb3." }
    $stopped = $true
    $watch = [Diagnostics.Stopwatch]::StartNew()
    Invoke-Sql "INSERT INTO resilience_ecommerce.public.essais VALUES ('$id-panne', 'panne');" | Out-Null
    $pendant = Invoke-Sql "SELECT count(*) FROM resilience_ecommerce.public.essais WHERE id LIKE '$id-%';"
    $writeSeconds = [Math]::Round($watch.Elapsed.TotalSeconds, 3)
} finally {
    if ($stopped) {
        & docker @compose start crdb3
        if ($LASTEXITCODE -ne 0) { throw "Impossible de redemarrer le noeud crdb3." }
    }
}

$watch = [Diagnostics.Stopwatch]::StartNew()
$allLive = $false
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Seconds 2
    $status = & docker @compose exec -T crdb1 cockroach node status --insecure --host=crdb1:26257 --format=csv
    if ($LASTEXITCODE -ne 0) { continue }
    $nodes = @($status | ConvertFrom-Csv)
    if ($nodes.Count -eq 3 -and @($nodes | Where-Object { $_.is_live -ne "true" }).Count -eq 0) {
        $allLive = $true
        break
    }
}
if (-not $allLive) { throw "Les trois noeuds ne sont pas redevenus actifs dans le delai imparti." }
$restartSeconds = [Math]::Round($watch.Elapsed.TotalSeconds, 3)
Invoke-Sql "INSERT INTO resilience_ecommerce.public.essais VALUES ('$id-apres', 'apres');" | Out-Null
$final = Invoke-Sql "SELECT count(*), count(DISTINCT id) FROM resilience_ecommerce.public.essais WHERE id LIKE '$id-%';"
$counts = $final[-1].Split("`t")
if ([int]$pendant[-1] -ne 2 -or [int]$counts[0] -ne 3 -or [int]$counts[1] -ne 3) {
    throw "Perte ou doublon detecte pendant le test : $($final[-1])"
}

$result = @{
    essai = $id
    noeuds = 3
    replicas_votants_avant = [int]$replicas[-1]
    operations_pendant_panne = [int]$pendant[-1]
    ecriture_pendant_panne_s = $writeSeconds
    retour_trois_noeuds_s = $restartSeconds
    lignes_finales = [int]$counts[0]
    identifiants_distincts = [int]$counts[1]
    limites = "Cluster local, panne d'un seul noeud ; pas une preuve de reprise Spark ou Kafka."
}
$result | ConvertTo-Json | Set-Content -Encoding UTF8 benchmarks\resilience_cluster.json
$result | ConvertTo-Json
