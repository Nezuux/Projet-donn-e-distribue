# Rapport technique

## 1. Architecture

Le projet sépare les données brutes rejouables (Bronze), nettoyées (Silver) et les agrégats (Gold). Redpanda transporte les clics, commandes et paiements via l'API Kafka. Cassandra permet les recherches par utilisateur ou produit ; CockroachDB porte les transactions métier. Spark Batch traite l'historique ; Spark Structured Streaming calcule les fenêtres et écrit directement leurs résultats dans Delta Gold.

Cassandra privilégie la disponibilité selon le niveau de cohérence choisi ; les essais locaux utilisent un seul nœud. CockroachDB utilise le consensus Raft et l'isolation sérialisable. Delta Lake fournit un journal transactionnel et la lecture de versions ; la déduplication reste une responsabilité du traitement.

```mermaid
flowchart LR
  GEN[Générateur] -->|historique| BR[Bronze Delta]
  BR --> BATCH[Spark Batch]
  BATCH --> SI[Silver Delta]
  SI --> GO[Gold batch]
  GEN -->|événements| K[Redpanda API Kafka]
  K --> ST[Spark Structured Streaming]
  ST --> GT[Gold streaming Delta]
  ST --> CP[Checkpoints]
  GEN --> CA[Cassandra]
  GEN --> CR[CockroachDB]
```

Le partitionnement Cassandra par utilisateur ou produit répond aux requêtes ciblées, mais une clé très sollicitée crée un point chaud ; avec un niveau de cohérence plus strict, les écritures peuvent devenir indisponibles si les réplicas requis manquent. CockroachDB exige une majorité Raft pour continuer à écrire : la disponibilité est sacrifiée si le quorum est perdu. Le cluster d'essai à trois réplicas tolère ainsi l'arrêt testé d'un nœud, pas de deux. Dans la topologie locale, le broker Redpanda unique et la machine hôte sont des points de défaillance.

Les clics Kafka sont publiés avec `user_id` comme clé ; commandes et paiements avec `order_id`, ce qui regroupe les événements d'une même clé dans une même partition. Les topics locaux n'ont qu'une partition et un seul réplica : l'ordre est limité à la partition et aucune redondance du broker n'est démontrée. Spark a été retenu parce que Structured Streaming partage le modèle DataFrame et les outils du batch ; Flink n'est pas nécessaire en plus.

## 2. Modèle distribué et transactions

Cassandra utilise notamment `user_id`, `event_day` et `event_ts` pour l'historique utilisateur, et `product_id` pour l'historique produit. Une forte concentration sur un produit peut créer un point chaud.

CockroachDB impose les clés, les montants non négatifs et une clé étrangère. Une démonstration effectue un rollback après insertion d'un paiement invalide. Le chargement CockroachDB observé sur un nœud unique reste limité à 1 000 commandes candidates : 989 commandes et 982 paiements.

Le chargement Cassandra corrigé parcourt tous les fichiers et accepte, par défaut, le jeu entier. À l'échelle 0,1, il a lu 505 000 lignes, rejeté 2 526 invalides et exécuté les écritures de 502 474 lignes valides avec doublons dans un keyspace isolé. Après réémissions identiques, les deux tables contiennent chacune 497 500 lignes, soit le nombre d'interactions Silver de cet essai. Les comptes ont été vérifiés indépendamment : `benchmarks/cassandra_01.json` et `benchmarks/cassandra_verification.json`. Il s'agit de comptages, non d'une comparaison exhaustive de chaque contenu. Les deux écritures par interaction ne sont pas atomiques entre elles ; le rejeu par clé primaire permet de réparer un chargement interrompu.

## 3. Lakehouse et qualité

Bronze conserve les champs sources et ajoute le chemin du fichier et l'horodatage de son ingestion dans chacune des six tables. Silver valide les références clients, produits et commandes, les dates, statuts et montants ; les lignes invalides sont isolées et les identifiants dédupliqués. Gold calcule le chiffre d'affaires des commandes payées associées à des paiements valides et la popularité des produits ; il comprend une table de faits de paiements valides ainsi que des dimensions clients et produits.

Sur le jeu réduit, les six tables Bronze ont été lues et leurs métadonnées vérifiées ; la somme des 433 faits Gold correspond au chiffre d'affaires de 68 521,99, avec 100 clients et 50 produits dans les dimensions. Preuve du traitement : `benchmarks/batch_metadata_test.json`.

Sur le jeu local à l'échelle 0,1 (505 000 interactions générées avec doublons), le pipeline enrichi a produit 497 500 interactions Silver, 2 526 interactions invalides, 250 commandes invalides et 505 paiements invalides. Le chiffre d'affaires calculé est de 6 642 661,26 pour 42 615 commandes distinctes. Ces chiffres remplacent ceux obtenus avant la correction des contrôles de références. Preuve : `benchmarks/batch_final.json`. Un test ciblé couvre références inconnues, dates et montants invalides et doublons.

La lecture `versionAsOf` a effectivement renvoyé `[1]` pour la version 0, puis `[1, 2]` pour la version 1 après une deuxième écriture. Preuve : `benchmarks/version_delta.json` ; reproductible avec `src/demonstration_version.py`.

## 4. Expériences Spark batch

Machine locale Windows, Intel Core i7-12700H (14 cœurs, 20 processeurs logiques), Java 17, Spark 3.5.1 et Delta 3.2.0. Les jeux petit et normal contiennent respectivement 5 037 et 500 000 interactions dédupliquées pour ces tests ; le jeu skew en contient 500 000. Trois répétitions par opération ; tableaux en cache, huit partitions, optimisation adaptative désactivée. Les temps sont des médianes de collecte, pas des temps de pipeline complet.

| Jeu | Agrégation référence | Agrégation salée | Jointure référence | Jointure broadcast |
|---|---:|---:|---:|---:|
| Petit | 0,215 s | 0,291 s | 0,267 s | 0,226 s |
| Normal | 0,162 s | 0,371 s | 0,195 s | 0,170 s |
| Skew | 0,089 s | 0,181 s | 0,121 s | 0,122 s |

![Comparaison des durées Spark batch](graphiques/spark_batch.svg)

Les résultats agrégés et les jointures sont équivalents entre variantes pour les trois jeux. Pour le jeu skew, les octets de shuffle lus médians sont 87 130 pour l'agrégation de référence et 1 668 629 avec salage. Les plans montrent une agrégation partielle puis un `Exchange` pour la référence, contre deux échanges avec salage ; les plans et les durées des tâches sont dans `benchmarks/experiences_spark.json`. Le salage est donc plus lent et plus coûteux ici ; aucun gain n'est établi. Les jeux normal et skew ne diffèrent pas uniquement par le skew, car le générateur consomme l'aléatoire différemment.

## 5. Streaming et reprise

Deux requêtes Spark lisent les mêmes topics, filtrent leurs événements, dédupliquent sous watermark, puis écrivent en mode append : fenêtres d'une minute par produit pour les clics et de cinq minutes pour les paiements valides. Le watermark normal est de 30 minutes ; l'essai ci-dessous utilise exceptionnellement 10 secondes.

Dans l'essai local, le producteur a envoyé d'abord 200 clics uniques à 19,97 clics/s et 20 paiements, puis, **pendant l'arrêt de Spark**, 1 000 clics uniques à 100 clics/s et 100 paiements. Des doublons ont été injectés. Après redémarrage avec les mêmes checkpoints, chacune des deux requêtes a lu le micro-lot accumulé de 1 401 messages, à 94,94 et 96,01 messages/s respectivement. Ces chiffres comptent tous les types de messages lus, et non uniquement les clics.

Après fermeture artificielle des fenêtres par des événements futurs, les tables Delta contiennent 1 200 clics et 120 paiements pour un montant total de 1 200, sans doublon de groupe. Un clic et un paiement volontairement trop tardifs ont chacun été rejetés par watermark. Ces vérifications et les métriques sont enregistrées dans `benchmarks/streaming_reprise.json` ; les journaux et tables permettant de les recalculer sont locaux et non inclus dans Git.

Le retard accumulé connu pendant l'arrêt était de 1 401 messages publiés ; le premier micro-lot après redémarrage les a lus en 14,754 s pour les clics et 14,591 s pour les paiements. Cette durée correspond au traitement du micro-lot, pas au temps total d'arrêt ou de redémarrage. Les totaux et l'absence de doublons de groupe sont conformes dans cet essai, sans prouver une garantie exactement-une-fois de bout en bout pour toutes les pannes possibles ; la déduplication est bornée par le watermark, et un événement trop tardif est rejeté.

La latence mesurée par groupe entre dernière publication et commit Delta s'étend de 407,299 à 781,902 s pour les clics et de 407,300 à 781,923 s pour les paiements ; elle inclut l'arrêt et l'attente de fermeture artificielle. Ce n'est pas une distribution de latence par événement, ni une mesure de performance en régime stable. Le second débit de cet essai a été produit durant l'arrêt.

Un second essai distinct a maintenu Spark actif pendant deux phases de 60 s, séparées de 30 s : 19,98 puis 100 clics uniques/s produits. Les médianes de débit des micro-lots non vides correspondant entièrement à chaque phase sont respectivement de 31,25 puis 161,30 messages/s pour la requête clics, et 31,25 puis 159,35 messages/s pour la requête paiements. Chaque requête lit tous les topics : ces chiffres incluent commandes, paiements et doublons, pas uniquement les clics ; ils ne sont pas additionnables. Les 10 082 messages des deux phases ont été lus par chaque requête. Après fermeture artificielle, 7 200 clics et 720 paiements pour 7 200 ont été vérifiés dans Delta. Deux clics et deux paiements tardifs ont été rejetés. Une première tentative d'envoi tardif a bien publié ses deux messages mais a échoué avant d'écrire son compte rendu à cause d'une division par zéro du chronomètre ; la seconde a réussi après correction. Preuve : `benchmarks/streaming_debits.json`.

![Débits observés lors des deux charges streaming](graphiques/streaming_debits.svg)

Pour cet essai, la latence par groupe dernière publication → commit varie de 24,197 à 64,176 s pour les clics et de 24,222 à 64,143 s pour les paiements. Elle inclut l'attente des fenêtres et leur fermeture artificielle ; ce n'est pas une latence de bout en bout par événement. Deux phases d'une minute ne démontrent pas la stabilité sur une longue durée.

## 6. Panne CockroachDB

Sur un cluster Docker isolé de trois nœuds, trois réplicas votants étaient présents. Une écriture et une lecture ont réussi pendant l'arrêt de `crdb3` en 1,247 s au total. Après redémarrage, les trois nœuds étaient de nouveau déclarés actifs en 5,334 s ; trois lignes distinctes étaient présentes avant, pendant et après la panne. Preuve : `benchmarks/resilience_cluster.json` ; procédure dans le README.

Il s'agit d'une panne d'un seul nœud sur une seule machine : ce n'est pas une preuve de reprise Spark ou Kafka, ni de tolérance à une panne de machine.

Un essai distinct a arrêté puis redémarré un broker Redpanda isolé, avec son volume persistant, pendant que Spark restait actif. La première phase était entièrement consommée avant l'arrêt ; la deuxième a été publiée après le redémarrage, pas pendant l'indisponibilité. Au final, chaque requête a lu les 562 messages des deux phases et les tables Delta contiennent les 400 clics et 40 paiements attendus, pour un montant de 400, sans doublon de groupe observé. Un événement tardif de chaque type a été rejeté. Le délai de 36,255 s entre le lancement de l'arrêt et celui du producteur après reprise comprend 20 s d'attente pendant l'arrêt et 15 s d'attente après redémarrage : ce n'est pas une mesure du temps minimal de récupération. Preuve : `benchmarks/streaming_panne_broker.json`. Un broker unique reste indisponible pendant son arrêt et ne démontre pas une haute disponibilité Kafka.

## 7. Limites et travaux restant à valider

- Mesurer la latence de bout en bout par événement et répéter les tests de charge plus longtemps si nécessaire.
- Le temps total de redémarrage, l'évolution du retard pendant les deux charges et une panne à chaque étape critique du commit n'ont pas été mesurés.
- Cassandra et Spark ne sont pas validés en cluster multi-machines ; CockroachDB n'a été chargé que sur un échantillon de commandes.
- Kubernetes : image testée localement avec Docker ; manifests non exécutés sur cluster. Le montage `hostPath` proposé pour kind suppose un seul nœud.
- Feast est un bonus non réalisé. Les résultats restent spécifiques à la machine et aux données locales ; aucun résultat n'est extrapolé à l'échelle complète.
