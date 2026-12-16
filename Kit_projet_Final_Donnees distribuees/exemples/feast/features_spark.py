"""
Exemple de départ (bonus Feast) : calculer les variables des clients avec Spark.

Pour chaque client et chaque jour, écrit un instantané des variables connues À LA FIN de ce jour :
  user_clicks_24h       nombre d'interactions sur les dernières 24 heures
  user_orders_7d        nombre de commandes payées sur les 7 derniers jours
  user_total_spend_30d  dépenses (commandes payées) sur les 30 derniers jours
  user_avg_order_30d    montant moyen d'une commande sur les 30 derniers jours

Entrée  : les CSV du générateur (à remplacer par VOS tables Silver dans le projet).
Sortie  : features/features_client.parquet  (user_id, event_timestamp, 4 variables)
Usage   : python features_spark.py donnees_brutes
"""
import os
import sys
from pyspark.sql import SparkSession, functions as F, Window

brut = sys.argv[1] if len(sys.argv) > 1 else "donnees_brutes"
spark = (SparkSession.builder.appName("features_client")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
lire = lambda chemin: spark.read.option("header", True).csv(chemin)

# --- Silver minimal. Dans le projet : lisez vos tables Silver, déjà nettoyées.
cmd = (lire(f"{brut}/commandes.csv")
       .dropDuplicates(["order_id"])                               # doublons réémis
       .filter((F.col("statut") == "payee") & F.col("user_id").isNotNull())
       .withColumn("montant", F.col("montant").cast("double"))
       .filter(F.col("montant") > 0)                               # montants invalides
       .withColumn("jour", F.to_date("date_commande")))
chemin_inter = f"{brut}/interactions" if os.path.isdir(f"{brut}/interactions") else f"{brut}/interactions.csv"
inter = (lire(chemin_inter)
         .dropDuplicates(["event_id"])
         .withColumn("ts", F.to_timestamp("event_ts"))
         .filter(F.col("user_id").isNotNull() & F.col("ts").isNotNull())
         .withColumn("jour", F.to_date("ts")))

# --- agrégats par client et par jour
cmd_j = cmd.groupBy("user_id", "jour").agg(F.count("*").alias("nb_cmd"), F.sum("montant").alias("depense"))
int_j = inter.groupBy("user_id", "jour").agg(F.count("*").alias("nb_clics"))

# --- grille complète client x jour : une valeur chaque jour, même sans activité
jours = inter.select(F.min("jour").alias("d0"), F.max("jour").alias("d1")) \
             .select(F.explode(F.sequence("d0", "d1")).alias("jour"))
clients = lire(f"{brut}/clients.csv").select("user_id")
grille = (clients.crossJoin(jours)
          .join(cmd_j, ["user_id", "jour"], "left")
          .join(int_j, ["user_id", "jour"], "left")
          .fillna(0, ["nb_cmd", "depense", "nb_clics"])
          .withColumn("n", F.datediff("jour", F.lit("2000-01-01"))))

def fenetre(nb_jours):
    """Les `nb_jours` derniers jours, jour courant compris."""
    return Window.partitionBy("user_id").orderBy("n").rangeBetween(-(nb_jours - 1), 0)

features = (grille
    .withColumn("user_clicks_24h", F.col("nb_clics").cast("long"))
    .withColumn("user_orders_7d", F.sum("nb_cmd").over(fenetre(7)).cast("long"))
    .withColumn("user_total_spend_30d", F.round(F.sum("depense").over(fenetre(30)), 2))
    .withColumn("nb_cmd_30d", F.sum("nb_cmd").over(fenetre(30)))
    .withColumn("user_avg_order_30d",
                F.when(F.col("nb_cmd_30d") > 0, F.round(F.col("user_total_spend_30d") / F.col("nb_cmd_30d"), 2))
                 .otherwise(F.lit(0.0)))
    # La valeur du jour J n'est connue qu'à la FIN de J : horodatage = J+1 à 00:00 UTC.
    .withColumn("event_timestamp", F.to_timestamp(F.date_add("jour", 1)))
    .select("user_id", "event_timestamp", "user_clicks_24h", "user_orders_7d",
            "user_total_spend_30d", "user_avg_order_30d"))

features.coalesce(1).write.mode("overwrite").parquet("features/features_client.parquet")
n = spark.read.parquet("features/features_client.parquet").count()
print(f"{n} instantanés écrits dans features/features_client.parquet")
spark.stop()
