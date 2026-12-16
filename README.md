# Real-Time E-Commerce Data Platform

Projet final individuel - données distribuées (M2). Ce dépôt fournit une chaîne batch, streaming, lakehouse et des configurations reproductibles.

## Contenu

- `src/generer_donnees_projet.py` : générateur fourni, copié dans le dépôt.
- `src/lakehouse_batch.py` : Bronze/Silver/Gold avec Delta Lake, indicateurs batch et benchmark.
- `src/streaming_pipeline.py` : Spark Structured Streaming sur Kafka, fenêtres, watermark, déduplication et checkpoints.
- `src/ingest_datastores.py` : chargement Cassandra et CockroachDB, démonstration de rollback.
- `sql/` : schémas CQL et SQL.
- `docker-compose.yml` : Cassandra, CockroachDB, Kafka-compatible Redpanda et Spark.
- `k8s/` : namespace et Job Spark reproductible.
- `docs/rapport.md` : rapport technique à compléter avec les mesures locales.
- `benchmarks/` : sorties JSON et logs des essais réellement exécutés.

## Prérequis

- Windows 10/11 avec Docker Desktop
- Python 3.10+
- PySpark 3.5.1
- Java 17

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Lancement rapide

1. Générer les données historiques réduites :
```powershell
.\scripts\generate_data.ps1
```

2. Exécuter le pipeline batch et le lakehouse :
```powershell
python src/lakehouse_batch.py --source donnees_brutes --lakehouse data/lakehouse --output benchmarks/batch.json
python src/test_project.py --source donnees_brutes --lakehouse data/lakehouse
```

3. Démarrer les services distribués :
```powershell
docker compose up -d cassandra cockroach redpanda spark-master spark-worker
docker compose ps
```

4. Initialiser Kafka et démarrer le flux :
```powershell
.\scripts\create_topics.ps1
Start-Process powershell -ArgumentList '-NoExit','-File','.\\scripts\\run_stream.ps1'
python src/streaming_pipeline.py --bootstrap localhost:9092 --checkpoint checkpoints/ecommerce --output data/streaming
```

5. Charger les bases :
```powershell
python src/ingest_datastores.py --source donnees_brutes --target cassandra
python src/ingest_datastores.py --source donnees_brutes --target cockroach
python src/ingest_datastores.py --source donnees_brutes --target rollback
```

## Benchmarks

Le script suivant génère un jeu normal et un jeu skew puis exécute les comparaisons :
```powershell
.\scripts\benchmark.ps1
```

Les essais doivent être répétés au moins trois fois. Le résultat final doit indiquer le matériel, l'échelle, le nombre de lignes, les temps médians et les limitations observées. Ne pas copier une mesure sans l'avoir produite sur votre machine.

## Kubernetes

Essai local possible avec un cluster kind/minikube :
```powershell
kubectl apply -f k8s/spark-namespace.yaml
kubectl apply -f k8s/spark-batch-job.yaml
kubectl -n ecommerce get jobs,pods
```

L'image `ecommerce-spark-batch:local` doit être construite ou chargée dans le cluster utilisé. `/opt/data` doit contenir les données générées et être monté via un volume partagé.

## Panne et reprise

Pour Kafka : arrêter Redpanda, laisser Spark tourner, reprendre Redpanda, observer la reprise depuis les checkpoints. Pour le batch : relancer le pipeline, vérifier les données Delta et les volumes. Les garanties sont celles effectivement observées ; un seul conteneur ne démontre pas la haute disponibilité d'un cluster.

## Architecture de référence

```mermaid
flowchart LR
  G[Simulateur Python] -->|CSV/Parquet| B[Bronze Delta]
  G -->|Kafka topics| K[Kafka / Redpanda]
  K --> SS[Spark Structured Streaming]
  SS --> S[Silver Delta]
  SS --> GOL[Gold temps réel]
  B --> SP[Spark Batch]
  SP --> S
  S --> GOLD[Gold batch]
  GOLD --> SQL[SQL / rapport]
  G --> C[Cassandra]
  G --> CR[CockroachDB]
  C -->|requêtes clés| SQL
  CR -->|transactions| SQL
```
