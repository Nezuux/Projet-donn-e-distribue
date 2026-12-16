# Real-Time E-Commerce Data Platform

Projet final individuel - données distribuées (M2). Plusieurs essais ont été exécutés localement. Les limites et les validations encore manquantes sont indiquées dans le rapport.

| Mission | État |
|---|---|
| Architecture et stockage | Cassandra chargé sur un nœud ; panne d'un nœud CockroachDB testée sur un cluster local isolé à trois nœuds |
| Lakehouse et batch | Exécutés à l'échelle 0.1 avec qualité Silver ; lecture d'une version Delta antérieure démontrée |
| Streaming | Reprise sur checkpoints et après panne d'un broker isolé, résultats Delta et rejet tardif vérifiés localement |
| Benchmarks | Comparaisons Spark répétées trois fois et deux débits streaming testés pendant 60 s chacun |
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
- `docs/rapport.md` : résultats, méthodologie et limites des essais.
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

Le chargement Cassandra lit tous les fichiers CSV d'interactions et ne limite plus le nombre de lignes par défaut. Il ignore les lignes invalides et affiche leurs nombres ; les écritures sont rejouables, mais les deux tables ne sont pas modifiées atomiquement ensemble. Utiliser `--cassandra-limite 10000` pour un essai limité ou `--cassandra-keyspace nom_test` pour isoler les données. Le contrôle par comptage complet est coûteux ; sur le jeu normal local :

```powershell
python src\ingest_datastores.py --source donnees_brutes --target cassandra --cassandra-keyspace ecommerce_charge_01 --rapport-cassandra benchmarks\cassandra_01.json
python src\verifier_cassandra.py --keyspace ecommerce_charge_01 --attendu 497500
```

Le résultat dépend des données générées : adapter `--attendu` et utiliser un keyspace neuf pour éviter d'y compter des données d'un précédent chargement. Les tables Bronze contiennent `_source_fichier` et `_ingestion_bronze_ts` ; les tables Gold comprennent les faits de paiements valides et les dimensions clients et produits.

## Benchmarks

Le script suivant génère un jeu normal et un jeu skew puis exécute les comparaisons :
```powershell
.\scripts\benchmark.ps1
```

Pour reproduire les comparaisons à trois répétitions (attention : la génération écrit dans les dossiers indiqués) :

```powershell
python src\generer_donnees_projet.py --echelle 0.001 --sortie data\bench_petit
python src\generer_donnees_projet.py --echelle 0.1 --sortie donnees_brutes
python src\generer_donnees_projet.py --echelle 0.1 --skew 0.4 --sortie donnees_skew
python src\benchmark_spark.py --petit data\bench_petit --normal donnees_brutes --skew donnees_skew --repetitions 3
python src\demonstration_version.py
```

Les plans physiques, volumes de shuffle et durées sont consignés dans `benchmarks/experiences_spark.json`. Le salage a été plus lent dans les essais locaux : il ne constitue pas ici un gain démontré.
Les graphiques du rapport sont générés à partir des résultats enregistrés avec `python src\generer_graphiques.py`.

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

L'essai CockroachDB utilise des volumes et un projet Compose distincts. Initialiser le cluster **uniquement lors de sa première création** :

```powershell
docker compose -p ecommerce-resilience -f docker-compose.resilience.yml up -d
docker compose -p ecommerce-resilience -f docker-compose.resilience.yml exec crdb1 cockroach init --insecure --host=crdb1:26257
.\scripts\test_resilience.ps1
docker compose -p ecommerce-resilience -f docker-compose.resilience.yml stop
```

Attendre que trois réplicas votants soient disponibles avant de lancer le script ; sinon celui-ci échoue explicitement. Les volumes ne sont pas supprimés. Cet essai arrête puis redémarre `crdb3` : il ne teste pas une panne Kafka.

L'essai streaming utilise des topics, checkpoints et dossiers **neufs** à chaque exécution ; ne pas réutiliser les données de l'essai précédent. Avec Redpanda démarré :

```powershell
docker exec ecommerce-kafka rpk topic create projet_reprise_nouveau_clicks projet_reprise_nouveau_orders projet_reprise_nouveau_payments --brokers localhost:9092
python src\streaming_pipeline.py --checkpoint checkpoints\reprise_nouveau --output data\reprise_nouveau --clicks-topic projet_reprise_nouveau_clicks --orders-topic projet_reprise_nouveau_orders --payments-topic projet_reprise_nouveau_payments --watermark "10 seconds" --sans-console
```

Dans un second terminal, produire la première phase avec `--prefixe projet_reprise_nouveau --rapport data\reprise_nouveau\production.jsonl --phase premier --debit 20 --duree 10`. Attendre que Spark la traite, arrêter Spark, puis produire la phase `second` avec `--debit 100 --duree 10`. Relancer exactement la même commande Spark et attendre le rattrapage. Produire ensuite `cloture`, attendre que les fenêtres soient écrites, puis produire `tardif` et attendre son traitement. Les quatre phases s'exécutent avec `python src\produire_benchmark_stream.py` et les mêmes options `--prefixe` et `--rapport`. La phase de clôture injecte des horodatages futurs artificiels, réservés à ce test.

```powershell
python src\analyser_streaming.py --dossier data\reprise_nouveau --rapport benchmarks\reprise_nouveau.json
```

Le rapport vérifie les totaux et les rejets tardifs ; la latence par agrégat inclut l'arrêt et l'attente de clôture. L'essai de référence ne prouve ni disponibilité de Kafka ni débit stable de bout en bout à 100 clics/s.

Un second essai a utilisé Spark actif aux deux débits. Pour le reproduire, utiliser encore de nouveaux topics et dossiers, laisser Spark fonctionner pendant les deux phases `premier --debit 20 --duree 60` puis `second --debit 100 --duree 60`, espacées de 30 secondes ; attendre le rattrapage avant `cloture`, puis `tardif`. Analyser les résultats avec les mêmes chemins et `python src\analyser_streaming.py --mode debits --dossier data\reprise_nouveau --rapport benchmarks\debits_nouveau.json`. Les essais sont courts et ne remplacent pas un test de charge prolongé.

La panne du broker a été testée séparément avec `docker-compose.kafka-test.yml`, le projet Compose `ecommerce-kafka-essai` et le port `19092` : démarrer ce projet, créer trois topics neufs sur `127.0.0.1:19092`, puis suivre le même protocole avec `--bootstrap 127.0.0.1:19092`. Après la première phase traitée, arrêter puis redémarrer uniquement le service `redpanda-test` avec les commandes ci-dessous, sans arrêter Spark. Attendre la disponibilité du broker avant d'envoyer la seconde phase et vérifier les résultats avec `--mode debits`.

```powershell
docker compose -p ecommerce-kafka-essai -f docker-compose.kafka-test.yml up -d
# Choisir un préfixe neuf pour chaque essai.
python -c "from kafka.admin import KafkaAdminClient, NewTopic; a=KafkaAdminClient(bootstrap_servers='127.0.0.1:19092'); a.create_topics([NewTopic(name='broker_nouveau_'+x,num_partitions=1,replication_factor=1) for x in ('clicks','orders','payments')]); a.close()"
docker compose -p ecommerce-kafka-essai -f docker-compose.kafka-test.yml stop redpanda-test
docker compose -p ecommerce-kafka-essai -f docker-compose.kafka-test.yml start redpanda-test
```

Ce test utilise un seul broker avec un volume persistant : pendant son arrêt, les publications sont indisponibles. Il vérifie une reprise, pas une haute disponibilité.

## Architecture de référence

```mermaid
flowchart LR
  G[Simulateur Python] -->|CSV/Parquet| B[Bronze Delta]
  G -->|Kafka topics| K[Kafka / Redpanda]
  K --> SS[Spark Structured Streaming]
  SS --> GOL[Gold temps réel Delta]
  B --> SP[Spark Batch]
  SP --> S
  S --> GOLD[Gold batch]
  GOLD --> SQL[SQL / rapport]
  G --> C[Cassandra]
  G --> CR[CockroachDB]
  C -->|requêtes clés| SQL
  CR -->|transactions| SQL
```
