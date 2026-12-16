import argparse
import csv
import re
from datetime import datetime
from pathlib import Path


def cassandra_load(source: Path, host: str):
    from cassandra.cluster import Cluster
    cluster = Cluster([host])
    session = cluster.connect()
    cql = open("sql/cassandra.cql", encoding="utf-8").read()
    for statement in cql.split(";"):
        if statement.strip():
            session.execute(statement)

    insert_user = session.prepare(
        "INSERT INTO ecommerce.interactions_by_user "
        "(user_id,event_day,event_ts,event_id,session_id,product_id,event_type,ingestion_ts,order_id) "
        "VALUES (?,?,?,?,?,?,?,?,?)"
    )
    insert_product = session.prepare(
        "INSERT INTO ecommerce.interactions_by_product "
        "(product_id,event_day,event_ts,event_id,user_id,session_id,event_type) "
        "VALUES (?,?,?,?,?,?,?)"
    )
    interaction_file = source / "interactions" / "part-00000.csv"
    if not interaction_file.exists():
        interaction_file = source / "interactions.csv"
    with open(interaction_file, newline="", encoding="utf-8") as f:
        for i, row in enumerate(csv.DictReader(f)):
            if not row["event_id"]:
                continue
            if not row["user_id"]:
                continue
            if not re.fullmatch(r"P[0-9]{5}", row["product_id"] or ""):
                continue
            event_ts = row["event_ts"]
            if len(event_ts) < 10:
                continue
            try:
                event_dt = datetime.strptime(event_ts, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
            day = event_dt.date()
            if i >= 100_000:
                break
            try:
                ingestion_dt = datetime.strptime(row["ingestion_ts"], "%Y-%m-%d %H:%M:%S")
            except ValueError:
                ingestion_dt = event_dt
            args = (row["user_id"], day, event_dt, row["event_id"], row["session_id"],
                    row["product_id"], row["event_type"], ingestion_dt, row["order_id"])
            session.execute(insert_user, args)
            session.execute(insert_product, (
                row["product_id"], day, event_dt, row["event_id"], row["user_id"],
                row["session_id"], row["event_type"],
            ))
    print("Cassandra: 100 000 lignes maximum chargées")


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
    parser.add_argument("--cockroach-dsn", default="postgresql://root@localhost:26257/ecommerce?sslmode=disable")
    parser.add_argument("--target", choices=["all", "cassandra", "cockroach", "rollback"], default="all")
    args = parser.parse_args()
    if args.target in ("all", "cassandra"):
        cassandra_load(Path(args.source), args.cassandra_host)
    if args.target in ("all", "cockroach"):
        cockroach_load(Path(args.source), args.cockroach_dsn)
    if args.target in ("all", "rollback"):
        rollback_demo(args.cockroach_dsn)


if __name__ == "__main__":
    main()
