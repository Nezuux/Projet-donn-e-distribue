import argparse
import csv
import json
import re
from datetime import datetime
from pathlib import Path


def cassandra_load(source: Path, host: str, keyspace: str = "ecommerce", limit: int | None = None):
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args

    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", keyspace):
        raise ValueError("Le nom du keyspace doit contenir 1 à 48 caractères minuscules, chiffres ou _")
    if limit is not None and limit < 1:
        raise ValueError("La limite Cassandra doit être positive")
    partitioned = sorted((source / "interactions").glob("*.csv"))
    files = partitioned or [source / "interactions.csv"]
    with (source / "clients.csv").open(newline="", encoding="utf-8") as file:
        users = {row["user_id"] for row in csv.DictReader(file)}
    with (source / "produits.csv").open(newline="", encoding="utf-8") as file:
        products = {row["product_id"] for row in csv.DictReader(file)}

    cluster = Cluster([host])
    try:
        session = cluster.connect()
        cql = Path("sql/cassandra.cql").read_text(encoding="utf-8")
        for statement in re.sub(r"\becommerce\b", keyspace, cql).split(";"):
            if statement.strip():
                session.execute(statement)
        insert_user = session.prepare(
            f"INSERT INTO {keyspace}.interactions_by_user "
            "(user_id,event_day,event_ts,event_id,session_id,product_id,event_type,ingestion_ts,order_id) "
            "VALUES (?,?,?,?,?,?,?,?,?)"
        )
        insert_product = session.prepare(
            f"INSERT INTO {keyspace}.interactions_by_product "
            "(product_id,event_day,event_ts,event_id,user_id,session_id,event_type) "
            "VALUES (?,?,?,?,?,?,?)"
        )
        read = invalid = accepted = 0
        user_batch, product_batch = [], []

        def flush():
            if user_batch:
                execute_concurrent_with_args(session, insert_user, user_batch, concurrency=64)
                execute_concurrent_with_args(session, insert_product, product_batch, concurrency=64)
                user_batch.clear()
                product_batch.clear()

        for interaction_file in files:
            with interaction_file.open(newline="", encoding="utf-8") as file:
                for row in csv.DictReader(file):
                    if limit is not None and read >= limit:
                        break
                    read += 1
                    if (
                        not row["event_id"] or row["user_id"] not in users
                        or row["product_id"] not in products or not row["session_id"]
                        or row["event_type"] not in {"view", "add_to_cart", "remove_from_cart", "purchase"}
                    ):
                        invalid += 1
                        continue
                    try:
                        event_dt = datetime.strptime(row["event_ts"], "%Y-%m-%d %H:%M:%S")
                        ingestion_dt = datetime.strptime(row["ingestion_ts"], "%Y-%m-%d %H:%M:%S")
                    except (ValueError, TypeError):
                        invalid += 1
                        continue
                    day = event_dt.date()
                    user_batch.append((
                        row["user_id"], day, event_dt, row["event_id"], row["session_id"],
                        row["product_id"], row["event_type"], ingestion_dt, row["order_id"],
                    ))
                    product_batch.append((
                        row["product_id"], day, event_dt, row["event_id"], row["user_id"],
                        row["session_id"], row["event_type"],
                    ))
                    accepted += 1
                    if len(user_batch) >= 1000:
                        flush()
            if limit is not None and read >= limit:
                break
        flush()
        result = {
            "keyspace": keyspace, "fichiers": [str(file) for file in files],
            "lignes_lues": read, "lignes_invalides": invalid,
            "lignes_acceptees_avec_doublons": accepted, "limite": limit,
        }
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return result
    finally:
        cluster.shutdown()


def cockroach_load(source: Path, dsn: str):
    import psycopg
    bootstrap_dsn = dsn.replace("/ecommerce?", "/defaultdb?").replace("/ecommerce", "/defaultdb")
    bootstrap = psycopg.connect(bootstrap_dsn)
    bootstrap.autocommit = True
    with bootstrap.cursor() as cur:
        cur.execute("CREATE DATABASE IF NOT EXISTS ecommerce")
    bootstrap.close()
    conn = psycopg.connect(dsn)
    conn.autocommit = False
    with conn.cursor() as cur, open(source / "commandes.csv", newline="", encoding="utf-8") as commands, open(source / "paiements.csv", newline="", encoding="utf-8") as payments:
        for statement in open("sql/cockroach.sql", encoding="utf-8").read().split(";"):
            if statement.strip():
                cur.execute(statement)
        command_rows = list(csv.DictReader(commands))
        payment_rows = list(csv.DictReader(payments))
        inserted_orders = set()
        for row in command_rows[:1000]:
            try:
                montant = float(row["montant"])
            except (TypeError, ValueError):
                continue
            if montant < 0 or not row["order_id"].startswith("O"):
                continue
            cur.execute(
                "INSERT INTO commandes (order_id,user_id,montant,statut,date_commande,nb_articles) "
                "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (order_id) DO NOTHING",
                (row["order_id"], row["user_id"], montant, row["statut"],
                 row["date_commande"], row["nb_articles"]),
            )
            inserted_orders.add(row["order_id"])
        by_order = {row["order_id"]: row for row in payment_rows if row["order_id"]}
        for row in command_rows[:1000]:
            if row["order_id"] not in inserted_orders:
                continue
            pay = by_order.get(row["order_id"])
            if pay:
                try:
                    payment_amount = float(pay["montant"])
                except (TypeError, ValueError):
                    continue
                if payment_amount < 0:
                    continue
                cur.execute(
                    "INSERT INTO paiements (payment_id,order_id,montant,statut,moyen,date_paiement) "
                    "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (payment_id) DO NOTHING",
                    (pay["payment_id"], pay["order_id"], payment_amount, pay["statut"],
                     pay["moyen"], pay["date_paiement"]),
                )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM commandes")
        print("CockroachDB commandes:", cur.fetchone()[0])
        cur.execute("SELECT count(*) FROM paiements")
        print("CockroachDB paiements:", cur.fetchone()[0])
    conn.close()


def rollback_demo(dsn: str):
    import psycopg
    conn = psycopg.connect(dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO commandes (order_id,user_id,montant,statut,date_commande,nb_articles) "
                "VALUES ('O-DEMO','U-DEMO',12.34,'en_attente','2026-10-01 12:00:00',1)"
            )
            cur.execute(
                "INSERT INTO paiements (payment_id,order_id,montant,statut,moyen,date_paiement) "
                "VALUES ('PAY-DEMO','O-DEMO',-1,'valide','carte','2026-10-01 12:00:05')"
            )
    except Exception as exc:
        conn.rollback()
        print("Rollback attendu:", str(exc).splitlines()[0])
    else:
        conn.commit()
    conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default="donnees_brutes")
    parser.add_argument("--cassandra-host", default="localhost")
    parser.add_argument("--cassandra-keyspace", default="ecommerce")
    parser.add_argument("--cassandra-limite", type=int)
    parser.add_argument("--rapport-cassandra")
    parser.add_argument("--cockroach-dsn", default="postgresql://root@localhost:26257/ecommerce?sslmode=disable")
    parser.add_argument("--target", choices=["all", "cassandra", "cockroach", "rollback"], default="all")
    args = parser.parse_args()
    if args.target in ("all", "cassandra"):
        result = cassandra_load(Path(args.source), args.cassandra_host, args.cassandra_keyspace, args.cassandra_limite)
        if args.rapport_cassandra:
            report = Path(args.rapport_cassandra)
            report.parent.mkdir(parents=True, exist_ok=True)
            report.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.target in ("all", "cockroach"):
        cockroach_load(Path(args.source), args.cockroach_dsn)
    if args.target in ("all", "rollback"):
        rollback_demo(args.cockroach_dsn)


if __name__ == "__main__":
    main()
