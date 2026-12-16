import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def spark_session(app_name="ecommerce-lakehouse"):
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def input_csv(spark, source, name):
    path = str(source / name)
    if name == "interactions":
        files = list((source / name).glob("*.csv")) if (source / name).exists() else list(source.glob("interactions/*.csv"))
        if files:
            return spark.read.option("header", True).option("inferSchema", True).csv([str(x) for x in files])
    return spark.read.option("header", True).option("inferSchema", True).csv(path + ".csv")


def to_delta(df, path, partition_by=None, mode="overwrite", overwrite_schema=False):
    writer = df.write.format("delta").mode(mode)
    if overwrite_schema:
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(path))


def bronze_table(frame, name):
    if {"_source_fichier", "_ingestion_bronze_ts"} & set(frame.columns):
        raise ValueError(f"Colonnes de métadonnées réservées déjà présentes dans {name}")
    return (
        frame.withColumn("_source_fichier", F.input_file_name())
        .withColumn("_ingestion_bronze_ts", F.current_timestamp())
    )


def silver_tables(clients, produits, interactions, commandes, paiements):
    clients_ref = clients.select("user_id").dropDuplicates().withColumn("_client_connu", F.lit(True))
    produits_ref = produits.select("product_id").dropDuplicates().withColumn("_produit_connu", F.lit(True))

    def split(df, condition):
        condition = F.coalesce(condition, F.lit(False))
        return df.filter(condition), df.filter(~condition)

    commandes = commandes.join(clients_ref, "user_id", "left")
    commandes_ok, commandes_invalides = split(
        commandes,
        F.col("order_id").isNotNull()
        & F.col("_client_connu")
        & F.col("montant").cast("decimal(12,2)").isNotNull()
        & (F.col("montant").cast("decimal(12,2)") >= 0)
        & F.col("statut").isin("payee", "en_attente", "annulee", "remboursee")
        & F.to_timestamp("date_commande").isNotNull()
        & (F.col("nb_articles") > 0),
    )
    commandes_ok = commandes_ok.drop("_client_connu").dropDuplicates(["order_id"])
    commandes_invalides = commandes_invalides.drop("_client_connu")

    interactions = interactions.join(clients_ref, "user_id", "left").join(produits_ref, "product_id", "left")
    interactions_ok, interactions_invalides = split(
        interactions,
        F.col("event_id").isNotNull()
        & F.col("_client_connu")
        & F.col("_produit_connu")
        & F.col("session_id").isNotNull()
        & F.col("event_type").isin("view", "add_to_cart", "remove_from_cart", "purchase")
        & F.to_timestamp("event_ts").isNotNull()
        & F.to_timestamp("ingestion_ts").isNotNull(),
    )
    interactions_invalides = interactions_invalides.drop("_client_connu", "_produit_connu")
    interactions_ok = (
        interactions_ok.drop("_client_connu", "_produit_connu")
        .dropDuplicates(["event_id"])
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("ingestion_ts", F.to_timestamp("ingestion_ts"))
        .join(produits.select("product_id", "categorie"), "product_id", "left")
    )

    orders_ref = commandes_ok.select(
        "order_id", F.col("montant").cast("decimal(12,2)").alias("_montant_commande")
    )
    paiements = paiements.join(orders_ref, "order_id", "left")
    paiements_ok, paiements_invalides = split(
        paiements,
        F.col("payment_id").isNotNull()
        & F.col("_montant_commande").isNotNull()
        & F.col("montant").cast("decimal(12,2)").isNotNull()
        & (F.col("montant").cast("decimal(12,2)") >= 0)
        & (F.col("montant").cast("decimal(12,2)") == F.col("_montant_commande"))
        & F.col("statut").isin("valide", "rembourse", "echoue", "en_cours")
        & F.to_timestamp("date_paiement").isNotNull(),
    )
    paiements_invalides = paiements_invalides.drop("_montant_commande")
    paiements_ok = (
        paiements_ok.drop("_montant_commande")
        .dropDuplicates(["payment_id"])
        .withColumn("date_paiement", F.to_timestamp("date_paiement"))
    )
    return (
        interactions_ok, interactions_invalides,
        commandes_ok, commandes_invalides,
        paiements_ok, paiements_invalides,
    )


def run(source: Path, lakehouse: Path, benchmark_json: Path, skew: bool = False):
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    lakehouse.mkdir(parents=True, exist_ok=True)

    clients = input_csv(spark, source, "clients")
    produits = input_csv(spark, source, "produits")
    interactions = input_csv(spark, source, "interactions")
    commandes = input_csv(spark, source, "commandes")
    lignes = input_csv(spark, source, "lignes_commande")
    paiements = input_csv(spark, source, "paiements")

    bronze = lakehouse / "bronze"
    silver = lakehouse / "silver"
    gold = lakehouse / "gold"
    for name, frame, partition in [
        ("clients", clients, None),
        ("produits", produits, None),
        ("interactions", interactions, ["event_type"]),
        ("commandes", commandes, None),
        ("lignes_commande", lignes, None),
        ("paiements", paiements, None),
    ]:
        to_delta(bronze_table(frame, name), bronze / name, partition, overwrite_schema=True)

    (
        valid_interactions, invalid_interactions,
        valid_commandes, invalid_commandes,
        valid_paiements, invalid_paiements,
    ) = silver_tables(clients, produits, interactions, commandes, paiements)

    to_delta(valid_interactions, silver / "interactions", ["event_type"])
    to_delta(valid_commandes, silver / "commandes")
    to_delta(valid_paiements, silver / "paiements")
    to_delta(invalid_interactions, silver / "quarantine_interactions")
    to_delta(invalid_commandes, silver / "quarantine_commandes")
    to_delta(invalid_paiements, silver / "quarantine_paiements")

    paid = valid_commandes.join(
        valid_paiements.select(
            F.col("order_id"),
            F.col("payment_id"),
            F.col("montant").alias("montant_paiement"),
            F.col("statut").alias("statut_paiement"),
        ),
        "order_id",
        "inner",
    ).filter((F.col("statut_paiement") == "valide") & (F.col("statut") == "payee"))

    ca = paid.agg(F.round(F.sum("montant_paiement"), 2).alias("chiffre_affaires"))
    ca_by_day = paid.withColumn("jour", F.to_date("date_commande")).groupBy("jour").agg(
        F.round(F.sum("montant_paiement"), 2).alias("chiffre_affaires"),
        F.countDistinct("order_id").alias("nombre_commandes"),
    )
    product_popularity = valid_interactions.groupBy("product_id").agg(
        F.count("*").alias("nombre_interactions"),
        F.countDistinct("user_id").alias("nombre_clients"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("nombre_achats"),
    ).join(produits, "product_id", "left")

    to_delta(ca_by_day, gold / "ca_par_jour")
    to_delta(product_popularity, gold / "popularite_produits")
    to_delta(clients.dropDuplicates(["user_id"]), gold / "dim_clients")
    to_delta(produits.dropDuplicates(["product_id"]), gold / "dim_produits")
    to_delta(
        paid.select("payment_id", "order_id", "user_id", "date_commande", "montant_paiement"),
        gold / "faits_paiements_valides",
    )

    ca_count = ca.collect()[0]["chiffre_affaires"]
    ca_by_day.orderBy("jour").show(10, truncate=False)
    product_popularity.orderBy(F.desc("nombre_interactions")).show(10, truncate=False)

    benchmark = {}
    reference_start = time.perf_counter()
    paid.join(valid_commandes, "order_id", "inner").count()
    benchmark["jointure_reference_s"] = round(time.perf_counter() - reference_start, 3)

    optimized = paid.hint("broadcast").join(valid_commandes, "order_id", "inner")
    optimized_start = time.perf_counter()
    optimized.count()
    benchmark["jointure_broadcast_s"] = round(time.perf_counter() - optimized_start, 3)

    skew_start = time.perf_counter()
    valid_interactions.groupBy("product_id").count().count()
    benchmark["groupby_reference_s"] = round(time.perf_counter() - skew_start, 3)

    benchmark.update({
        "chiffre_affaires": ca_count,
        "nombre_commandes": paid.select("order_id").distinct().count(),
        "nombre_interactions_silver": valid_interactions.count(),
        "invalides_interactions": invalid_interactions.count(),
        "invalides_commandes": invalid_commandes.count(),
        "invalides_paiements": invalid_paiements.count(),
        "skew_scenario": skew,
    })
    benchmark_json.parent.mkdir(parents=True, exist_ok=True)
    benchmark_json.write_text(json.dumps(benchmark, ensure_ascii=False, indent=2), encoding="utf-8")

    print(json.dumps(benchmark, ensure_ascii=False, indent=2))
    spark.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default="donnees_brutes")
    parser.add_argument("--lakehouse", default="data/lakehouse")
    parser.add_argument("--output", default="benchmarks/batch.json")
    parser.add_argument("--skew", action="store_true")
    args = parser.parse_args()
    run(Path(args.source), Path(args.lakehouse), Path(args.output), args.skew)


if __name__ == "__main__":
    main()
