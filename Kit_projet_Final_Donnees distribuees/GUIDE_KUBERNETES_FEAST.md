# Guide du projet : Kubernetes (mission 7) et Feast (bonus, mission 6)

Ce guide explique comment produire ces deux parties du projet, pas à pas.
Les fichiers de départ sont dans `exemples/k8s/` et `exemples/feast/`.
Copiez-les dans votre dépôt, puis **adaptez-les** à vos propres tables : ce sont des points de départ, pas des solutions.

---

## Ce qui est attendu, en résumé

| | Minimum (socle) | Bien | Approfondissement |
|---|---|---|---|
| **Kubernetes** (mission 7) | Manifests de **votre** job Spark, **expliqués**, et leurs **limites** | Le job a tourné sur un cluster local (k3s ou kind), avec **preuves** : `kubectl get pods`, logs | Spark Operator, plusieurs nœuds, MinIO, supervision |
| **Feast** (bonus, jusqu'à +2) | Variables calculées avec Spark, déclarées dans Feast, **récupération historique** | **Contrôle** d'une valeur recalculée à la main, explication de la **jointure à date** | Magasin en ligne, `feast serve`, déploiement sur Kubernetes |

> Règle d'or : **ne jamais déclarer réussi un essai qui n'a pas tourné.** Si votre machine ne permet pas Kubernetes,
> livrez les manifests et écrivez honnêtement ce qui manque. C'est accepté.

---

# Partie 1 : Spark sur Kubernetes

## 1.1 Choisir son cluster local

| Votre machine | Outil conseillé | Pourquoi |
|---|---|---|
| Linux, ou une VM Linux avec `sudo` | **k3s** | Un Kubernetes complet en une commande, sans Docker |
| Windows ou macOS avec Docker Desktop | **kind** | Kubernetes dans des conteneurs Docker |
| Moins de 8 Gio de mémoire | **aucun** | Manifests expliqués seulement ; écrivez-le dans le README |

Il faut environ **6 Gio de mémoire libre** pour un driver et 2 executors.

## 1.2 Installer

**k3s** (Linux) :
```bash
curl -sfL https://get.k3s.io | sh -s - --write-kubeconfig-mode 644
kubectl get nodes                      # attendre : Ready (30 s environ)
sudo k3s crictl pull docker.io/library/spark:3.5.3-scala2.12-java17-python3-ubuntu   # image lourde : une seule fois
```

**kind** (Docker Desktop) :
```bash
# installer kind et kubectl : https://kind.sigs.k8s.io/docs/user/quick-start/
mkdir -p projet
kind create cluster --name projet --config k8s/kind-config.yaml     # rend ./projet visible dans le nœud
docker pull spark:3.5.3-scala2.12-java17-python3-ubuntu
kind load docker-image spark:3.5.3-scala2.12-java17-python3-ubuntu --name projet
```

## 1.3 Préparer le code et les données

Sur un cluster d'**un seul nœud**, le plus simple est de déposer le code et les données sur le disque du nœud.
Le manifest les monte dans le driver **et** dans les executors, au même chemin `/srv/projet`.

```
/srv/projet/              (k3s)      ou   ./projet/  (kind, monté sur /srv/projet)
├── app/etl.py            votre job Spark : il lit sys.argv[1] et écrit dans sys.argv[2]
├── donnees_brutes/       sortie du générateur
└── lakehouse/            créé par le job
```

```bash
sudo mkdir -p /srv/projet/app && sudo cp etl.py /srv/projet/app/
sudo cp -r donnees_brutes /srv/projet/
sudo chmod -R 777 /srv/projet          # l'image Spark tourne avec l'utilisateur 185 : il doit pouvoir écrire
```

Votre `etl.py` ne change pas par rapport à votre version locale : seuls les chemins sont passés en arguments.
**Ne mettez pas** `.master("local[*]")` dans le code : c'est `spark-submit` qui choisit où Spark tourne.

## 1.4 Lancer et observer

```bash
kubectl apply -f k8s/spark-rbac.yaml         # compte « spark » et ses droits (une seule fois)
kubectl apply -f k8s/spark-etl-pod.yaml      # lance spark-submit dans le cluster
kubectl get pods -w                          # dans un second terminal
```

Ce que vous devez voir : `spark-etl` → `etl-…-driver` → `etl-…-exec-1`, `exec-2` → les executors disparaissent →
le driver passe en `Completed`.

```bash
kubectl logs -l spark-role=driver --tail=50  # la sortie de votre job
kubectl top pods                             # CPU et mémoire pendant le calcul (k3s)
kubectl describe pod <nom>                   # si un pod reste en Pending ou en erreur
kubectl delete pod --all                     # ménage avant un nouvel essai
```

**Une expérience simple pour le rapport :** relancez avec `spark.executor.instances=1`, `2`, puis `4`, notez les
durées (trois fois chacune, médiane) et expliquez pourquoi le gain n'est pas proportionnel.

## 1.5 Ce qu'il faut mettre dans le dépôt

- `k8s/spark-rbac.yaml`, `k8s/spark-etl-pod.yaml` et, si vous le préparez, `k8s/sparkapplication-etl.yaml` ;
- dans le README : les commandes de la section 1.4 et **une explication de chaque bloc** des manifests
  (compte de service, mode cluster, ressources, volumes) ;
- les **preuves** si le job a tourné : sortie de `kubectl get pods -w`, extrait des logs, durées mesurées ;
- les **limites**, écrites honnêtement.

**Limites à discuter dans le rapport** (choisissez celles qui s'appliquent) :
- un seul nœud : on montre le **mécanisme**, pas la **tolérance aux pannes** ni la haute disponibilité ;
- `hostPath` ne marche qu'avec un nœud : sur un vrai cluster, les données vont sur un **stockage objet** (MinIO, S3) ;
- si le **driver** meurt, le job échoue : il faut une relance (Spark Operator, `restartPolicy`) ;
- le démarrage des pods coûte plusieurs secondes : inutile pour de petits jobs.

## 1.6 Pannes fréquentes

| Symptôme | Cause | Correction |
|---|---|---|
| `Forbidden … cannot create pods` | RBAC absent | `kubectl apply -f k8s/spark-rbac.yaml` |
| Pod en `Pending` | Pas assez de CPU ou de mémoire | Moins d'executors, ou `spark.executor.memory=1g` |
| `ErrImagePull` / `ImagePullBackOff` | Image absente du nœud | `crictl pull` (k3s) ou `kind load docker-image` (kind) |
| `OOMKilled` | Mémoire dépassée | Augmenter `spark.executor.memory` ou réduire `--echelle` |
| `Path does not exist: /srv/projet/…` | Dossier non monté ou mal placé | Vérifier `/srv/projet` sur le nœud (`kind-config.yaml` pour kind) |
| `Permission denied` en écriture | Utilisateur 185 dans l'image | `sudo chmod -R 777 /srv/projet` |

## 1.7 Pour aller plus loin (facultatif)

- **Spark Operator** : installez-le avec Helm, puis `kubectl apply -f k8s/sparkapplication-etl.yaml`
  et `kubectl get sparkapplications`. Avantage : relance automatique, job versionné dans Git.
- **Image dédiée** : `k8s/Dockerfile` met votre code dans l'image (forme de production).
- **Delta Lake** : décommentez les lignes `--packages` de `spark-etl-pod.yaml` (le pod doit avoir accès à Internet).

---

# Partie 2 : Feast (bonus, jusqu'à +2 points)

## 2.1 Le principe, en trois phrases

- **Spark calcule** les variables ; **Feast déclare, date et sert** les variables. Feast ne calcule rien.
- Chaque valeur porte un **horodatage** qui dit **quand elle est connue** : la valeur du jour J (calculée sur toute la
  journée) n'est connue qu'à **J+1, 00:00**.
- La **jointure à date** (point-in-time) donne, pour chaque (client, instant), le **dernier instantané antérieur ou
  égal** : jamais une valeur du futur, donc **pas de fuite d'information**.

## 2.2 Installer Feast (dans un environnement séparé)

Feast demande **Python 3.10 ou 3.11**. Ne l'installez pas dans le Python de Spark.
```bash
python3.11 -m venv ~/feast
~/feast/bin/pip install feast            # plusieurs minutes
~/feast/bin/feast version
```

## 2.3 Calculer les variables avec Spark

Copiez le contenu de `exemples/feast/` dans un dossier `feast/` de votre dépôt. **Toutes les commandes Feast se
lancent depuis ce dossier.**
```bash
cd feast
python features_spark.py ../donnees_brutes        # avec le Python de Spark (conteneur Jupyter des TP)
# → features/features_client.parquet : une ligne par client et par jour
```

L'exemple calcule 4 variables : `user_clicks_24h`, `user_orders_7d`, `user_total_spend_30d`, `user_avg_order_30d`.
**À faire dans votre projet :**
- lire **vos tables Silver** (déjà dédupliquées et nettoyées) au lieu des CSV bruts ;
- vérifier que les doublons, les commandes non payées et les montants invalides sont bien exclus ;
- ajouter si vous voulez `product_popularity_24h`, avec une **seconde entité** `produit` et une seconde vue.

Pourquoi une **grille complète client × jour** ? Pour qu'un client inactif ait quand même une valeur (0) chaque jour.
Sans elle, Feast renverrait une valeur ancienne ou nulle.

## 2.4 Déclarer les variables

`exemples/feast/depot_feast/` contient :
- `feature_store.yaml` : magasin hors ligne en fichiers, magasin en ligne SQLite ;
- `definitions.py` : l'**entité** `client` (clé `user_id`), la **source** Parquet, la **vue** et son **TTL** (2 jours).

```bash
cd depot_feast && ~/feast/bin/feast apply && cd ..
```

## 2.5 Récupérer l'historique (la preuve principale)

```bash
~/feast/bin/python feast_projet.py historique
```

Choisissez **vos** demandes de façon à montrer la jointure à date : le même client à 09:00 et à 23:59 un jour J
(même valeur : celle connue à la fin de J-1), puis à **00:00 le jour J+1** (la valeur change).
Expliquez ce résultat dans le rapport.

## 2.6 Contrôler une valeur

```bash
~/feast/bin/python feast_projet.py controle ../donnees_brutes
# U000042, dépenses 30 j connues le 2026-11-25 15:30:00 : à la main 515.51 ; Feast 515.51 ; IDENTIQUE
```

Ces chiffres correspondent à `--echelle 0.1 --graine 42` ; les vôtres dépendent de vos paramètres.
Si les deux valeurs diffèrent : vérifiez la fenêtre (30 jours **se terminant la veille**), la déduplication et les filtres.

## 2.7 Servir en ligne (facultatif)

```bash
~/feast/bin/python feast_projet.py enligne   # materialize, puis lecture de la dernière valeur par client
```

## 2.8 Ce qu'il faut mettre dans le dépôt

- le script Spark des variables, `depot_feast/` (sans son dossier `data/`, régénéré par `feast apply`) ;
- la sortie de la récupération historique et son **explication** (pourquoi 09:00 et 00:00 diffèrent) ;
- le **contrôle** à la main ;
- dans le rapport : le choix de l'horodatage, du TTL et la façon dont vous évitez la fuite d'information.

## 2.9 Pièges fréquents

| Symptôme | Cause | Correction |
|---|---|---|
| `feast: command not found` | Venv non utilisé | `~/feast/bin/feast`, `~/feast/bin/python` |
| `FileNotFoundError … features_client.parquet` | Script lancé au mauvais endroit ou Spark pas encore passé | Lancer depuis le dossier qui contient `depot_feast/` et `features/` |
| `Feature view … does not exist` | `feast apply` oublié | `cd depot_feast && ~/feast/bin/feast apply` |
| Toutes les valeurs sont nulles | Instants hors de la période des données ou au-delà du TTL | Demander des instants entre le 01/10 et le 01/12/2026 |
| Valeur qui « voit » la journée en cours | Horodatage au jour J au lieu de J+1 | `event_timestamp` = lendemain 00:00 |

---

## Arborescence conseillée dans votre dépôt

```
k8s/            spark-rbac.yaml, spark-etl-pod.yaml, sparkapplication-etl.yaml, kind-config.yaml
feast/          features_spark.py, feast_projet.py, depot_feast/{feature_store.yaml, definitions.py}
app/            etl.py et vos autres jobs Spark
docs/preuves/   sorties kubectl, logs, captures, mesures
```

Ajoutez à `.gitignore` : `features/`, `depot_feast/data/`, `donnees_brutes/`, `lakehouse/`.
