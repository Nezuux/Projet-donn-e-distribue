import argparse
import json
import threading
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import StructType, StructField, StringType


class ProgressListener(StreamingQueryListener):
    def __init__(self, path):
        super().__init__()
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        with self.lock:
            with self.path.open("a", encoding="utf-8") as output:
                output.write(json.dumps(json.loads(event.progress.json), ensure_ascii=False) + "\n")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--checkpoint", default="checkpoints/ecommerce")
    parser.add_argument("--output", default="data/streaming")
    parser.add_argument("--clicks-topic", default="clicks")
    parser.add_argument("--orders-topic", default="orders")
    parser.add_argument("--payments-topic", default="payments")
    parser.add_argument("--watermark", default="30 minutes")
    parser.add_argument("--sans-console", action="store_true")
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
    spark.streams.addListener(ProgressListener(str(Path(args.output) / "progress.jsonl")))

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", ",".join([args.clicks_topic, args.orders_topic, args.payments_topic]))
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
    flat = flat.withColumn("event_time", F.to_timestamp("event_ts")).withColumn(
        "publication_time", F.to_timestamp("ts_envoi")
    )

    dedup_clicks = (
        flat.filter(
            (F.col("topic") == args.clicks_topic)
            & F.col("event_id").isNotNull()
            & F.col("user_id").isNotNull()
            & F.col("product_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("publication_time").isNotNull()
            & F.col("event_type").isin("view", "add_to_cart", "remove_from_cart", "purchase")
        )
        .withWatermark("event_time", args.watermark)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    clicks_per_minute = (
        dedup_clicks.groupBy(F.window("event_time", "1 minute"), F.col("product_id"))
        .agg(F.count("*").alias("nombre_clics"), F.max("publication_time").alias("derniere_publication"))
    )

    payments = (
        flat.withColumn("montant", F.col("montant").cast("decimal(12,2)"))
        .filter(
            (F.col("topic") == args.payments_topic)
            & (F.col("statut") == "valide")
            & F.col("payment_id").isNotNull()
            & F.col("order_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("publication_time").isNotNull()
            & (F.col("montant") >= 0)
        )
        .withWatermark("event_time", args.watermark)
        .dropDuplicatesWithinWatermark(["payment_id"])
    )
    payments_5min = (
        payments.groupBy(F.window("event_time", "5 minutes"))
        .agg(
            F.sum("montant").alias("montant_valide"),
            F.count("*").alias("nombre_paiements"),
            F.max("publication_time").alias("derniere_publication"),
        )
    )

    if not args.sans_console:
        (
            clicks_per_minute.writeStream
            .format("console")
            .option("truncate", False)
            .outputMode("update")
            .option("checkpointLocation", args.checkpoint + "/clicks")
            .start()
        )
        (
            payments_5min.writeStream
            .format("console")
            .option("truncate", False)
            .outputMode("update")
            .option("checkpointLocation", args.checkpoint + "/payments")
            .start()
        )
    (
        clicks_per_minute.writeStream
        .queryName("clicks_delta")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint + "/clicks_delta")
        .option("path", args.output + "/gold/clicks_1min")
        .trigger(processingTime="5 seconds")
        .start()
    )
    (
        payments_5min.writeStream
        .queryName("payments_delta")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint + "/payments_delta")
        .option("path", args.output + "/gold/payments_5min")
        .trigger(processingTime="5 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
