import argparse
import json
import uuid
from pathlib import Path

from delta.tables import DeltaTable

from lakehouse_batch import spark_session


def main():
    parser = argparse.ArgumentParser(description="Démonstration reproductible du time travel Delta")
    parser.add_argument("--table", default="data/demonstration_version")
    parser.add_argument("--rapport", default="benchmarks/version_delta.json")
    args = parser.parse_args()

    spark = spark_session("demonstration-version-delta")
    spark.sparkContext.setLogLevel("WARN")
    table_path = str(Path(args.table).resolve())
    run_id = uuid.uuid4().hex

    try:
        first = spark.createDataFrame([(run_id, 1)], ["essai", "valeur"])
        second = spark.createDataFrame([(run_id, 2)], ["essai", "valeur"])
        first.write.format("delta").mode("append").save(table_path)
        version_1 = DeltaTable.forPath(spark, table_path).history(1).select("version").first()["version"]
        second.write.format("delta").mode("append").save(table_path)
        version_2 = DeltaTable.forPath(spark, table_path).history(1).select("version").first()["version"]

        def values(version):
            return sorted(
                row["valeur"] for row in
                spark.read.format("delta").option("versionAsOf", version).load(table_path)
                .filter(f"essai = '{run_id}'").select("valeur").collect()
            )

        avant, apres = values(version_1), values(version_2)
        if avant != [1] or apres != [1, 2]:
            raise AssertionError(f"Lectures Delta inattendues : {avant}, {apres}")
        result = {
            "table": args.table, "essai": run_id,
            "version_anterieure": version_1, "valeurs_anterieures": avant,
            "version_recente": version_2, "valeurs_recentes": apres,
        }
        Path(args.rapport).parent.mkdir(parents=True, exist_ok=True)
        Path(args.rapport).write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        print(json.dumps(result, indent=2, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
