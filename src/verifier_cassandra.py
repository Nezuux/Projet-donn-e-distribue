import argparse
import json
import re
from pathlib import Path

from cassandra.cluster import Cluster


def main():
    parser = argparse.ArgumentParser(description="Vérifie les deux index Cassandra")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--keyspace", default="ecommerce")
    parser.add_argument("--attendu", type=int, required=True)
    parser.add_argument("--rapport", default="benchmarks/cassandra_verification.json")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", args.keyspace):
        parser.error("Nom de keyspace invalide")
    if args.attendu < 0:
        parser.error("--attendu doit être positif ou nul")

    cluster = Cluster([args.host])
    try:
        session = cluster.connect()
        counts = {}
        for table in ("interactions_by_user", "interactions_by_product"):
            result = session.execute(f"SELECT count(*) FROM {args.keyspace}.{table}", timeout=180)
            counts[table] = result.one()[0]
        if any(count != args.attendu for count in counts.values()):
            raise AssertionError(f"Attendu {args.attendu} lignes par table, obtenu {counts}")
        report = {"keyspace": args.keyspace, "attendu": args.attendu, "comptes": counts}
        output = Path(args.rapport)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
