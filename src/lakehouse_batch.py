import argparse
import json
import shutil
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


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


def to_delta(df, path, partition_by=None, mode="overwrite"):
    writer = df.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(path))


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
    to_delta(clients, bronze / "clients")
    to_delta(produits, bronze / "produits")
    to_delta(interactions, bronze / "interactions", ["event_type"])
    to_delta(commandes, bronze / "commandes")
    to_delta(lignes, bronze / "lignes_commande")
    to_delta(paiements, bronze / "paiements")

    valid_interactions = interactions.filter(
        F.col("event_id").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("product_id").rlike("^P[0-9]{5}$")
        & F.col("event_type").isin("view", "add_to_cart", "remove_from_cart", "purchase")
        & F.coalesce(F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss"), F.lit(None)).isNotNull()
    )
    invalid_interactions = interactions.exceptAll(valid_interactions)
    valid_interactions = valid_interactions.dropDuplicates(["event_id"]).withColumn(
        "event_ts", F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss")
    ).withColumn("ingestion_ts", F.to_timestamp("ingestion_ts", "yyyy-MM-dd HH:mm:ss"))

    valid_commandes = commandes.filter(
        F.col("order_id").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("montant").cast(DoubleType()).isNotNull()
        & (F.col("montant").cast(DoubleType()) >= 0)
    ).dropDuplicates(["order_id"]).withColumn("montant", F.col("montant").cast(DoubleType()))

    valid_paiements = paiements.filter(
        F.col("payment_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("montant").cast(DoubleType()).isNotNull()
        & (F.col("montant").cast(DoubleType()) >= 0)
        & F.col("order_id").rlike("^O[0-9]{7}$")
    ).dropDuplicates(["payment_id"]).withColumn(
        "date_paiement", F.to_timestamp("date_paiement", "yyyy-MM-dd HH:mm:ss")
    ).withColumn("montant", F.col("montant").cast(DoubleType()))

    invalid_commandes = commandes.exceptAll(valid_commandes)
    invalid_paiements = paiements.exceptAll(valid_paiements)

    to_delta(valid_interactions, silver / "interactions", ["event_type"])
    to_delta(valid_commandes, silver / "commandes")
    to_delta(valid_paiements, silver / "paiements")
    to_delta(invalid_interactions, silver / "quarantine_interactions")
    to_delta(invalid_commandes, silver / "quarantine_commandes")
    to_delta(invalid_paiements, silver / "quarantine_paiements")

    paid = valid_commandes.join(
        valid_paiements.select(
            F.col("order_id"),
            F.col("montant").alias("montant_paiement"),
            F.col("statut").alias("statut_paiement"),
        ),
        "order_id",
        "inner",
    ).filter(F.col("statut_paiement") == "valide")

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
