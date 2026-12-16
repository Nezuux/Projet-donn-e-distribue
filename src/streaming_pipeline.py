import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--checkpoint", default="checkpoints/ecommerce")
    parser.add_argument("--output", default="data/streaming")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("ecommerce-streaming")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
        .config("spark.hadoop.io.native.lib.available", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", "clicks,orders,payments")
        .option("startingOffsets", "earliest")
        .load()
    )
    value = raw.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset").cast("string").alias("kafka_offset"),
        F.col("timestamp").alias("broker_ts"),
        F.from_json(
            F.col("value").cast("string"),
            StructType([
                StructField("event_id", StringType()),
                StructField("payment_id", StringType()),
                StructField("order_id", StringType()),
                StructField("user_id", StringType()),
                StructField("product_id", StringType()),
                StructField("event_type", StringType()),
                StructField("montant", StringType()),
                StructField("statut", StringType()),
                StructField("event_ts", StringType()),
                StructField("ts_envoi", StringType()),
            ]),
        ).alias("data"),
    )
    flat = value.select("topic", "partition", "kafka_offset", "broker_ts", "data.*")
    flat = flat.withColumn(
        "event_time",
        F.coalesce(
            F.to_timestamp("event_ts"),
            F.to_timestamp("ts_envoi"),
        ),
    ).withColumn(
        "latency_seconds",
        F.unix_timestamp("broker_ts") - F.unix_timestamp("event_time"),
    )

    dedup_clicks = (
        flat.filter(F.col("topic") == "clicks")
        .withWatermark("event_time", "30 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    clicks_per_minute = (
        dedup_clicks.filter(F.col("event_type").isin("view", "add_to_cart", "remove_from_cart", "purchase"))
        .groupBy(F.window("event_time", "1 minute"), F.col("product_id"))
        .agg(F.count("*").alias("nombre_clics"))
    )

    payments = (
        flat.filter((F.col("topic") == "payments") & (F.col("statut") == "valide"))
        .withWatermark("event_time", "30 minutes")
        .dropDuplicatesWithinWatermark(["payment_id"])
        .withColumn("montant", F.col("montant").cast("decimal(12,2)"))
    )
    payments_5min = (
        payments.groupBy(F.window("event_time", "5 minutes"))
        .agg(F.sum("montant").alias("montant_valide"), F.count("*").alias("nombre_paiements"))
    )

    query_clicks = (
        clicks_per_minute.writeStream
        .format("console")
        .option("truncate", False)
        .outputMode("update")
        .option("checkpointLocation", args.checkpoint + "/clicks")
        .start()
    )
    query_clicks_lake = (
        clicks_per_minute.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint + "/clicks_delta")
        .option("path", args.output + "/gold/clicks_1min")
        .start()
    )
    query_payments = (
        payments_5min.writeStream
        .format("console")
        .option("truncate", False)
        .outputMode("update")
        .option("checkpointLocation", args.checkpoint + "/payments")
        .start()
    )
    query_payments_lake = (
        payments_5min.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint + "/payments_delta")
        .option("path", args.output + "/gold/payments_5min")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
