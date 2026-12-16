# Rapport technique

## 1. Architecture

Le projet sépare les données brutes rejouables (Bronze), les données nettoyées (Silver) et les agrégats analytiques (Gold). Kafka transporte les clics, commandes et paiements. Cassandra optimise les historiques par utilisateur ou produit. CockroachDB porte les transactions métier. Spark Batch traite l'historique et Spark Structured Streaming traite les flux.

### Choix CAP

- Cassandra privilégie l'écriture disponible et la tolérance aux partitions. Le modèle local est en cohérence `ONE`; un cluster réel devrait documenter les niveaux `QUORUM` ou `ALL`.
- CockroachDB utilise le consensus Raft et le sérialisable, au prix d'une latence plus élevée en partition ou sous charge.
- Redpanda fournit une API Kafka compatible pour les essais locaux.
- Delta Lake ajoute un journal transactionnel, une déduplication applicative et la lecture de versions.

## 2. Modèle distribué

Cassandra utilise `user_id` puis `event_day` et `event_ts` pour l'historique utilisateur, et `product_id` pour l'historique produit. Les deux requêtes deviennent de bonnes requêtes par partition. Le risque de hot spot provient de P00042 sous le scénario skew.

CockroachDB impose les clés primaires, les montants non négatifs, l'unicité de la commande par paiement et une clé étrangère. La transaction de démonstration insère une commande puis un paiement invalide et attend un rollback.

## 3. Lakehouse

Bronze conserve les données générées. Silver retire les identifiants invalides, déduplique les clés, parse les types et isole les quarantaines. Gold contient le chiffre d'affaires quotidien et la popularité des produits.

Le journal `_delta_log` est présent. La lecture effective d'une version antérieure reste à démontrer ; la seule présence du journal n'est pas une preuve de time travel.

## 4. Spark batch

Les indicateurs sont :

- chiffre d'affaires des paiements validés ;
- nombre de commandes distinctes ;
- popularité des produits par nombre d'interactions.

Les paiements sont dédupliqués par `payment_id` avant jointure. Les plans physiques doivent être collectés avec `explain()` et le Spark UI.

## 5. Streaming

Topics : `clicks` clé `user_id`, `orders` clé `order_id`, `payments` clé `order_id`. Les fenêtres obligatoires sont une minute pour les clics par produit et cinq minutes pour les paiements validés.

Le pipeline utilise un watermark de 30 minutes, une déduplication d'événements par identifiant sous watermark et des checkpoints distincts. Les données trop anciennes peuvent être exclues par la logique de fenêtre. La reprise avec le même checkpoint reste à vérifier expérimentalement.

## 6. Résilience

Procédure :

1. démarrer Kafka et Spark ;
2. produire 300 secondes ;
3. arrêter Redpanda ;
4. relever les offsets, doublons et produits ;
5. redémarrer Redpanda ;
6. relancer Spark avec le même checkpoint ;
7. constater les offsets non encore écrits et les données rejouées.

Un seul conteneur Redpanda ne constitue pas une preuve de haute disponibilité.

## 7. Expérimentations

Renseigner uniquement les valeurs mesurées.

| Test | Machine | Échelle | Volume | Résultat |
|---|---|---:|---:|---|
| Jointure Spark | Windows local, Java/Spark 3.5.1, 505k interactions | 0.1 | 50.5k commandes | Référence 0.590 s, broadcast 0.669 s |
| GroupBy/agrégat | Windows local, Spark 3.5.1 | 0.1 | 505k interactions | 1.149 s |
| Lakehouse | Windows local, Delta Spark 3.2.0 | 0.1 | 505k interactions, 50.5k commandes | Exécution terminée |
| Skew | Windows local, Spark 3.5.1, P00042 | 0.1 | 505k interactions | GroupBy 1.246 s ; P00042 reçoit 199 135 interactions |
| Streaming mix | Windows local, Redpanda, Spark 3.5.1 | 0.1 | 3000 clics / 95 commandes / 30 s | Producteur : 100 clics/s visés, sans retard annoncé ; débit traité et latence non mesurés |
| Transaction CockroachDB | CockroachDB v24.1.4 nœud unique | 0.1 | 1000 commandes candidates | Rollback annoncé sur montant négatif ; vérifier l'absence de la commande après l'échec |
| Chargement local | Cassandra 4.1 et CockroachDB v24.1.4 | 0.1 | 989 commandes, 982 paiements ; 19256 interactions Cassandra observées | Chargement Cassandra interrompu ; ces chiffres ne prouvent pas la haute disponibilité |

Résultat batch réel :

- chiffre d'affaires Silver/Gold : 6 642 661,26 ;
- commandes payées distinctes : 42 615 ;
- interactions Silver : 498 125 ;
- quarantaines interactions : 1 897 ;
- quarantaines commandes : 750 ;
- quarantaines paiements : 617 ;
- premier produit : P00750 avec 13 132 interactions.

## 8. Limites

- CockroachDB est lancé en nœud unique dans Docker Compose.
- Cassandra est lancé en nœud unique.
- Redpanda remplace Kafka mais expose une API compatible Kafka.
- Spark est local ou compose à deux processus, pas un vrai cluster distribué.
- Kubernetes : image Spark et Delta construite et testée localement avec Docker ; manifests non exécutés sur cluster. Le montage `hostPath` proposé pour kind suppose un seul nœud.
- Les comparaisons de jointure ne démontrent pas encore l'équivalence des résultats ni les volumes de shuffle ; la correction du skew reste à mesurer.
- Les preuves de reprise après panne, de deux volumes batch, de deux débits streaming et de latence de bout en bout restent à produire.
