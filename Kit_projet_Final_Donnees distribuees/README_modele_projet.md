# Real-Time E-Commerce Data Platform

> **Modèle de README pour le projet final.** Copiez ce fichier à la racine de votre dépôt sous le nom `README.md`,
> puis remplacez chaque passage entre `< >`. Supprimez les lignes d'aide qui commencent par `>`.
> Le projet est évalué **sans soutenance finale** : ce README doit permettre à l'évaluateur de tout comprendre,
> lancer et vérifier **seul**.

**Auteur :** `<Prénom NOM>` · M2 Big Data & IA · Données distribuées · Sup de Vinci Nantes
**Dernière mise à jour :** `<date>`

---

## 1. En bref

`<3 à 5 lignes : ce que fait votre plateforme, les briques retenues, ce qui fonctionne et ce qui ne fonctionne pas.>`

| Mission | État | Où le trouver |
|---|---|---|
| 1. Architecture | ✅ / 🟡 / ❌ | `docs/ARCHITECTURE.md` |
| 2. Stockage (Cassandra, CockroachDB) | | `stockage/` |
| 3. Lakehouse Bronze / Silver / Gold | | `lakehouse/` |
| 4. Spark batch | | `batch/` |
| 5. Kafka et streaming | | `streaming/` |
| 6. Feast (bonus) | | `feast/` |
| 7. Déploiement et résilience | | `docker-compose.yml`, `k8s/` |

> ✅ fait et prouvé · 🟡 partiel (dites ce qui manque) · ❌ non fait. Un 🟡 honnête vaut mieux qu'un ✅ sans preuve.

## 2. Prérequis

| Élément | Version utilisée |
|---|---|
| Machine | `<processeur, nombre de cœurs, mémoire (Gio), système>` |
| Docker / Docker Compose | `<version>` |
| Python | `<version>` |
| Spark | `<version>` |
| Kubernetes local (facultatif) | `<k3s / kind, version>` |
| Feast (bonus) | `<version>`, dans un venv Python 3.11 |

## 3. Démarrage rapide

> Les commandes exactes, dans l'ordre, copiables telles quelles. Testez-les sur un clone propre de votre dépôt.

```bash
git clone <url> && cd <depot>

# 1. Données
python generer_donnees_projet.py --echelle 0.1 --graine 42

# 2. Services (par profils : inutile de tout lancer en même temps)
docker compose --profile stockage up -d        # Cassandra, CockroachDB
docker compose --profile flux up -d            # Kafka

# 3. Chargement des bases
<commande>

# 4. Lakehouse et batch
<commande>

# 5. Streaming
python generer_donnees_projet.py --flux --cible kafka --debit 100 --duree 300
<commande du job streaming>

# 6. Arrêt
docker compose down
```

**Durée totale constatée :** `<x min>` à l'échelle `<0.1>`.

## 4. Architecture

> Reprenez le schéma de référence du sujet et **précisez vos choix**. Le détail va dans `docs/ARCHITECTURE.md`.

| Composant | Votre choix | Justification (1 à 2 phrases) |
|---|---|---|
| Interactions | Cassandra, RF = `<3>`, cohérence `<QUORUM>` | `<CAP, disponibilité en écriture…>` |
| Commandes et paiements | CockroachDB, `<3>` nœuds | `<transactions, cohérence forte…>` |
| Base montrant la tolérance aux pannes | `<laquelle, combien de nœuds>` | |
| Topics Kafka | `clicks` (clé `user_id`, `<n>` partitions), … | `<ordre par client…>` |
| Moteur de flux | Spark Structured Streaming / Flink | |
| Format de table | Delta Lake / Iceberg | |

**Points de défaillance identifiés :** `<liste courte>`

## 5. Modèle de données

### Cassandra
```sql
CREATE TABLE <...> (...) PRIMARY KEY ((<clé de partition>), <clé de clustering>);
```
`<La requête servie par chaque table. Le risque de hot spot identifié et comment vous le limitez.>`

### CockroachDB
`<Tables, contraintes d'intégrité, transaction métier démontrée (avec rollback).>`

### Lakehouse
| Couche | Tables | Partitionnement | Règles appliquées |
|---|---|---|---|
| Bronze | | | brut + métadonnées d'ingestion |
| Silver | | | typage, déduplication, invalides isolés |
| Gold | | | agrégats métier, variables |

**Versioning :** `<commande qui lit une version antérieure, et son résultat>`

## 6. Traitements

### Spark batch
`<Les indicateurs calculés (CA des commandes payées, nombre de commandes, popularité des produits),`
`comment vous évitez de compter deux fois un paiement réémis, ce que montre explain().>`

### Streaming
`<Agrégations, fenêtres, watermark (valeur et justification), déduplication, checkpoint,`
`sort des événements trop tardifs, garantie de livraison réellement obtenue.>`

## 7. Spark sur Kubernetes

> Minimum attendu : les manifests **expliqués** et leurs **limites**. Voir `GUIDE_KUBERNETES_FEAST.md` du kit.

**Cluster utilisé :** `<k3s / kind / aucun : pourquoi>`

```bash
kubectl apply -f k8s/spark-rbac.yaml
kubectl apply -f k8s/spark-etl-pod.yaml
kubectl get pods -w
kubectl logs -l spark-role=driver --tail=50
```

| Bloc du manifest | Rôle |
|---|---|
| `serviceAccountName: spark` | `<…>` |
| `--deploy-mode cluster` | `<…>` |
| `spark.executor.instances / cores / memory` | `<…>` |
| volumes `hostPath` (ou stockage objet) | `<…>` |

**Preuves :** `docs/preuves/k8s_pods.txt`, `docs/preuves/k8s_logs.txt` `<ou « non exécuté : raison »>`
**Limites :** `<un seul nœud ; hostPath ; relance du driver ; …>`

## 8. Feast (bonus)

> Facultatif, jusqu'à +2 points. Supprimez cette section si vous ne le faites pas.

```bash
cd feast
python features_spark.py ../lakehouse/silver            # calcul des variables avec Spark
cd depot_feast && ~/feast/bin/feast apply && cd ..
~/feast/bin/python feast_projet.py historique            # jointure à date
~/feast/bin/python feast_projet.py controle ../donnees_brutes
```

| Variable | Définition | Fenêtre |
|---|---|---|
| `user_clicks_24h` | | 24 h |
| `user_orders_7d` | | 7 jours |
| `user_total_spend_30d` | | 30 jours |
| `user_avg_order_30d` | | 30 jours |

**Horodatage choisi et pourquoi :** `<valeur du jour J connue à J+1 00:00…>`
**TTL :** `<valeur et justification>`
**Résultat de la jointure à date :** `<tableau, et explication de ce qui change à minuit>`
**Contrôle :** `<valeur à la main = valeur Feast>`

## 9. Expériences et résultats

> Pour chaque expérience : configuration, volume, paramètres, méthode de mesure, **trois essais, médiane**.
> Ne jamais inventer un résultat. Si un essai échoue, expliquez le goulot d'étranglement.

| Expérience | Configuration comparée | Résultat (médiane de 3) | Fichier de preuve |
|---|---|---|---|
| Jointures Spark | référence / optimisée | `<durée, shuffle>` | `docs/preuves/…` |
| Skew | équilibré / `--skew 0.4` / corrigé | | |
| Scalabilité | 2 volumes batch, 2 débits streaming | `<durée, débit, latence>` | |
| Résilience | normal / panne de `<composant>` / reprise | `<temps de reprise, pertes, doublons>` | |

**Latence de bout en bout :** définie comme `<entre ts_envoi et l'écriture du résultat>`.

## 10. Résilience

`<Le protocole de panne (quel composant, comment, à quel moment), ce qui s'est passé, le bilan : pertes, doublons,`
`temps de reprise. Distinguez reprise du traitement et haute disponibilité réelle.>`

## 11. Limites connues et pistes

- `<Ce qui ne fonctionne pas ou n'a pas été testé, et pourquoi.>`
- `<Volumes réellement traités par rapport aux volumes cibles.>`
- `<Ce que vous feriez avec plus de temps ou de ressources.>`

## 12. Organisation du dépôt

```
README.md                 ce fichier
docs/                     ARCHITECTURE.md, rapport.pdf, preuves/
docker-compose.yml
stockage/                 scripts CQL et SQL, chargement
lakehouse/                jobs Bronze, Silver, Gold
batch/                    job Spark et benchmarks
streaming/                producteur, job de flux
k8s/                      manifests Kubernetes
feast/                    variables et dépôt Feast (bonus)
```

**Non versionné** (voir `.gitignore`) : données générées, lakehouse, `features/`, `depot_feast/data/`, secrets.
