$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot\..

Write-Host "Docker services:"
docker compose ps

Write-Host "`nRedpanda topics:"
docker exec ecommerce-kafka rpk topic list --brokers localhost:9092

Write-Host "`nCockroach health:"
curl.exe -fsS http://localhost:8080/health

Write-Host "`nCassandra:"
docker exec ecommerce-cassandra cqlsh localhost -e "DESCRIBE CLUSTER"
