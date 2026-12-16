# Real-Time E-Commerce Data Platform

Projet final individuel - données distribuées (M2). Le pipeline batch et un essai streaming ont été exécutés localement. Le projet reste à compléter et à vérifier avant remise.

| Mission | État |
|---|---|
| Architecture et stockage | Partiel : bases locales à un nœud, sans preuve de haute disponibilité |
| Lakehouse et batch | Exécutés à l'échelle 0.1 ; qualité et lecture d'une version antérieure à vérifier |
| Streaming | Agrégats observés en console ; reprise, latence et résultats Delta à démontrer |
| Benchmarks | Mesures exploratoires disponibles ; correction du skew, deux volumes et deux débits à comparer |
| Kubernetes | Configuration préparée ; image testée localement, pas de test sur cluster |
| Feast | Bonus non réalisé |

## Contenu

- `src/generer_donnees_projet.py` : générateur fourni, copié dans le dépôt.
- `src/lakehouse_batch.py` : Bronze/Silver/Gold avec Delta Lake, indicateurs batch et benchmark.
- `src/streaming_pipeline.py` : Spark Structured Streaming sur Kafka, fenêtres, watermark, déduplication et checkpoints.
- `src/ingest_datastores.py` : chargement Cassandra et CockroachDB, démonstration de rollback.
- `sql/` : schémas CQL et SQL.
- `docker-compose.yml` : Cassandra, CockroachDB, Kafka-compatible Redpanda et Spark.
- `k8s/` : image, namespace, droits et soumission Spark en mode cluster.
- `docs/rapport.md` : rapport technique à compléter avec les mesures locales.
- `benchmarks/` : sorties JSON et logs des essais réellement exécutés.

## Prérequis

- Windows 10/11 avec Docker Desktop
- Python 3.10+
- PySpark 3.5.1
- Java 17
- Pour Spark natif sous Windows : `HADOOP_HOME` pointant vers une installation Hadoop compatible contenant `bin\winutils.exe` et, pour le streaming testé ici, `bin\hadoop.dll`. Le test de l'image Docker n'en dépend pas.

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

## Kubernetes : configuration préparée, non exécutée sur cluster

L'exemple utilise **kind**, Docker Desktop, `kind` et `kubectl`. Prévoir environ 6 Gio de mémoire disponible dans Docker. Depuis la racine du projet, préparer un dossier partagé et générer un petit jeu :

```powershell
New-Item -ItemType Directory -Force data\k8s
python src\generer_donnees_projet.py --echelle 0.001 --sortie data\k8s\donnees_brutes
```

Dans `k8s\kind-config.yaml`, remplacer le chemin `hostPath` par le chemin **absolu** du dossier `data\k8s` créé ci-dessus. Il est monté dans le nœud kind sous `/srv/projet`. Puis :

```powershell
docker build -f k8s\Dockerfile -t ecommerce-spark-batch:3.5.1 .
kind create cluster --name ecommerce --config k8s\kind-config.yaml
kind load docker-image ecommerce-spark-batch:3.5.1 --name ecommerce
kubectl apply -f k8s\spark-namespace.yaml
kubectl apply -f k8s\spark-rbac.yaml
kubectl apply -f k8s\spark-batch-job.yaml
kubectl -n ecommerce get pods -w
```

Dans un second terminal, contrôler la soumission puis le résultat du driver :

```powershell
kubectl -n ecommerce logs job\ecommerce-spark-batch
kubectl -n ecommerce get pods -l spark-role=driver
kubectl -n ecommerce logs -l spark-role=driver --tail=100
```

Le Job soumet l'application en mode `cluster`. Le compte `spark` et ses droits permettent la création du driver et des executors dans le namespace `ecommerce`. Le driver demande deux executors de 1 cœur et 1 Gio chacun. L'image contient le script batch et Delta Lake 3.2.0 ; les données et résultats sont partagés via `hostPath`. Les sorties attendues sont `data\k8s\lakehouse` et `data\k8s\batch.json`. L'utilisateur 185 de l'image doit pouvoir écrire dans le dossier partagé.

**Limites :** l'image a été construite et le traitement exécuté en mode local dans Docker sur un petit jeu, mais aucun cluster Kubernetes n'était configuré pour tester les manifests. Avec kind et `hostPath`, un seul nœud ne prouve ni disponibilité ni tolérance aux pannes ; utiliser un stockage partagé adapté sur plusieurs nœuds. Le succès du Job de soumission ne suffit pas : vérifier aussi le statut et les logs du driver. Pour relancer, créer un nouveau Job après avoir supprimé uniquement le Job de soumission précédent.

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
