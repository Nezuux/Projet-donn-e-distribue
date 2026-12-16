$ErrorActionPreference = "Stop"
$container = "ecommerce-kafka"
docker exec $container rpk topic create clicks orders payments --brokers localhost:9092
