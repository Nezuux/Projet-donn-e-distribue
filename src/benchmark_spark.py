import argparse
import json
import statistics
import time
import uuid
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser(description="Comparaisons Spark avec mesures et contrôle d'équivalence")
    parser.add_argument("--petit", default="data/k8s-smoke/donnees_brutes")
    parser.add_argument("--normal", default="donnees_brutes")
    parser.add_argument("--skew", default="donnees_skew")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", default="benchmarks/experiences_spark.json")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions doit être positif")

    log_dir = Path("data") / "spark_event_logs" / uuid.uuid4().hex
    log_dir.mkdir(parents=True)
    spark = (
        SparkSession.builder.appName("comparaisons-spark")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", log_dir.resolve().as_uri())
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    evidence = {"repetitions": args.repetitions, "jeux": {}}
    jobs = {}

    def measure(name, build_frame):
        samples, baseline = [], None
        plan = None
        for iteration in range(args.repetitions):
            frame = build_frame()
            job_id = f"{name}-{iteration}"
            spark.sparkContext.setJobGroup(job_id, name)
            started = time.perf_counter()
            rows = sorted(tuple(row) for row in frame.collect())
            duration = time.perf_counter() - started
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            spark.sparkContext.setLocalProperty("spark.job.description", None)
            if baseline is not None and rows != baseline:
                raise AssertionError(f"Résultats incohérents entre répétitions pour {name}")
            baseline = rows
            plan = frame._jdf.queryExecution().executedPlan().toString()
            samples.append({"groupe": job_id, "duree_s": round(duration, 3)})
            jobs[job_id] = samples[-1]
        return {
            "durees_s": [sample["duree_s"] for sample in samples],
            "mediane_s": round(statistics.median(sample["duree_s"] for sample in samples), 3),
            "plan_physique": plan,
            "essais": samples,
        }, baseline

    try:
        for label, source in [("petit", args.petit), ("normal", args.normal), ("skew", args.skew)]:
            path = Path(source)
            input_path = path / "interactions" if (path / "interactions").is_dir() else path / "interactions.csv"
            events = (
                spark.read.option("header", True).csv(str(input_path))
                .select("event_id", "product_id")
                .filter(F.col("event_id").isNotNull() & F.col("product_id").isNotNull())
                .dropDuplicates(["event_id"])
                .cache()
            )
            products = spark.read.option("header", True).csv(str(path / "produits.csv")).select(
                "product_id", "categorie"
            ).cache()
            volume = events.count()
            products.count()
            def by_product():
                return events.groupBy("product_id").count()

            def salted():
                return (
                    events.withColumn("sel", F.pmod(F.xxhash64("event_id"), F.lit(32)))
                    .groupBy("product_id", "sel").count()
                    .groupBy("product_id").agg(F.sum("count").alias("count"))
                )

            results = {"lignes_dedup": volume}
            results["agregation_reference"], base_rows = measure(label + "-groupby", by_product)
            results["agregation_salee"], salt_rows = measure(label + "-sale", salted)
            if base_rows != salt_rows:
                raise AssertionError(f"Résultats skew différents pour {label}")
            results["equivalence_agregation"] = True
            def reference():
                return by_product().join(products.hint("merge"), "product_id", "inner").select(
                    "product_id", "categorie", "count"
                )

            def optimized():
                return by_product().join(F.broadcast(products), "product_id", "inner").select(
                    "product_id", "categorie", "count"
                )
            results["jointure_reference"], ref_rows = measure(label + "-jointure", reference)
            results["jointure_broadcast"], broadcast_rows = measure(label + "-broadcast", optimized)
            if ref_rows != broadcast_rows:
                raise AssertionError(f"Résultats des jointures différents pour {label}")
            results["equivalence_jointures"] = True
            evidence["jeux"][label] = results
            events.unpersist()
            products.unpersist()
    finally:
        spark.stop()

    stages = {}
    task_metrics = []
    for event_file in log_dir.glob("*"):
        if not event_file.is_file():
            continue
        with event_file.open(encoding="utf-8") as file:
            for line in file:
                event = json.loads(line)
                if event.get("Event") == "SparkListenerJobStart":
                    group = event.get("Properties", {}).get("spark.jobGroup.id")
                    if group in jobs:
                        for stage_id in event.get("Stage IDs", []):
                            stages[stage_id] = group
                elif event.get("Event") == "SparkListenerTaskEnd":
                    task_metrics.append(event)

    for task in task_metrics:
        group = stages.get(task.get("Stage ID"))
        if not group:
            continue
        sample = jobs[group]
        metrics = task.get("Task Metrics", {})
        sample["shuffle_read_bytes"] = sample.get("shuffle_read_bytes", 0) + (
            metrics.get("Shuffle Read Metrics", {}).get("Remote Bytes Read", 0)
            + metrics.get("Shuffle Read Metrics", {}).get("Local Bytes Read", 0)
        )
        sample["shuffle_write_bytes"] = sample.get("shuffle_write_bytes", 0) + (
            metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
        )
        sample.setdefault("taches_duree_ms", []).append(metrics.get("Executor Run Time", 0))

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(evidence, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Résultats et plans : {output}")


if __name__ == "__main__":
    main()
