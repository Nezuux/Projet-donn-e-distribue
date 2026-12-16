import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(description="Production contrôlée pour les mesures streaming")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--prefixe", default="projet_bench")
    parser.add_argument("--phase", required=True, choices=["premier", "second", "cloture", "tardif"])
    parser.add_argument("--debit", type=int, default=20)
    parser.add_argument("--duree", type=int, default=10)
    parser.add_argument("--rapport", default="data/bench_stream_1/production.jsonl")
    args = parser.parse_args()
    if args.debit < 1 or args.duree < 1:
        parser.error("--debit et --duree doivent être positifs")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    start = time.perf_counter()
    sent = clicks = payments = duplicates = 0

    def publish(topic, key, value):
        nonlocal sent
        producer.send(f"{args.prefixe}_{topic}", key=key, value=value).get(timeout=30)
        sent += 1

    try:
        if args.phase == "cloture":
            future = (datetime.now(timezone.utc) + timedelta(minutes=7)).isoformat()
            sent_at = datetime.now(timezone.utc).isoformat()
            publish("clicks", "barriere", {
                "event_id": "barriere-clic", "user_id": "barriere", "product_id": "barriere",
                "event_type": "view", "event_ts": future, "ts_envoi": sent_at,
            })
            publish("payments", "barriere", {
                "payment_id": "barriere-paiement", "order_id": "barriere", "statut": "valide",
                "montant": "1.00", "event_ts": future, "ts_envoi": sent_at,
            })
        elif args.phase == "tardif":
            old = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
            sent_at = datetime.now(timezone.utc).isoformat()
            publish("clicks", "tardif", {
                "event_id": "tardif-clic", "user_id": "tardif", "product_id": "tardif",
                "event_type": "view", "event_ts": old, "ts_envoi": sent_at,
            })
            publish("payments", "tardif", {
                "payment_id": "tardif-paiement", "order_id": "tardif", "statut": "valide",
                "montant": "1.00", "event_ts": old, "ts_envoi": sent_at,
            })
        else:
            for second in range(args.duree):
                for i in range(args.debit):
                    number = second * args.debit + i
                    now = datetime.now(timezone.utc).isoformat()
                    event_id = f"{args.phase}-{number}"
                    user = f"u{number % 10}"
                    order_id = f"o-{event_id}"
                    event = {
                        "event_id": event_id, "user_id": user, "product_id": f"p{number % 5}",
                        "event_type": "view", "event_ts": now, "ts_envoi": now,
                    }
                    publish("clicks", user, event)
                    clicks += 1
                    if number % 10 == 0:
                        publish("clicks", user, event)
                        duplicates += 1
                        publish("orders", order_id, {
                            "order_id": order_id, "user_id": user, "event_ts": now, "ts_envoi": now,
                        })
                        payment = {
                            "payment_id": f"pay-{event_id}", "order_id": order_id, "statut": "valide",
                            "montant": "10.00", "event_ts": now, "ts_envoi": now,
                        }
                        publish("payments", order_id, payment)
                        publish("payments", order_id, payment)
                        payments += 1
                        duplicates += 1
                wait = start + second + 1 - time.perf_counter()
                if wait > 0:
                    time.sleep(wait)
            now = datetime.now(timezone.utc).isoformat()
            publish("clicks", "invalid", {
                "event_id": f"{args.phase}-invalide", "user_id": None, "product_id": "p0",
                "event_type": "view", "event_ts": now, "ts_envoi": now,
            })
        producer.flush(timeout=30)
    finally:
        producer.close()

    elapsed = time.perf_counter() - start
    result = {
        "phase": args.phase, "debit_vise_clics_s": args.debit, "duree_visee_s": args.duree,
        "duree_reelle_s": round(elapsed, 3), "clics_uniques_valides": clicks,
        "paiements_uniques_valides": payments, "doublons": duplicates,
        "messages_envoyes": sent, "clics_par_seconde": round(clicks / elapsed, 2) if clicks else 0.0,
    }
    Path(args.rapport).parent.mkdir(parents=True, exist_ok=True)
    with Path(args.rapport).open("a", encoding="utf-8") as file:
        file.write(json.dumps(result, ensure_ascii=False) + "\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
