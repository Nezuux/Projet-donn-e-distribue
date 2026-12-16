import argparse
import json
import statistics
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq


def main():
    parser = argparse.ArgumentParser(description="Contrôle les agrégats et la latence des essais streaming")
    parser.add_argument("--dossier", default="data/bench_stream_2")
    parser.add_argument("--rapport", default="benchmarks/streaming_reprise.json")
    parser.add_argument("--mode", choices=["reprise", "debits"], default="reprise")
    args = parser.parse_args()
    root = Path(args.dossier)
    production = [
        json.loads(line) for line in (root / "production.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    progress = [
        json.loads(line) for line in (root / "progress.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    phases = [item for item in production if item["phase"] in ("premier", "second")]
    if [item["phase"] for item in phases] != ["premier", "second"]:
        raise ValueError("Le rapport doit contenir exactement les phases premier puis second.")
    expected_clicks = sum(item["clics_uniques_valides"] for item in phases)
    expected_payments = sum(item["paiements_uniques_valides"] for item in phases)
    result = {
        "production": production,
        "watermark": "10 seconds (test uniquement)",
        "definition_latence": (
            "Horodatage du commit Delta moins la dernière publication de chaque agrégat ; "
            "cette mesure inclut une éventuelle interruption et l'attente de fermeture des fenêtres."
        ),
        "agregats": {},
        "progression": {},
    }

    for kind, field, expected in [
        ("clicks_1min", "nombre_clics", expected_clicks),
        ("payments_5min", "nombre_paiements", expected_payments),
    ]:
        table = root / "gold" / kind
        rows, latencies = [], []
        for log in sorted((table / "_delta_log").glob("*.json")):
            actions = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
            commit = next(action["commitInfo"] for action in actions if "commitInfo" in action)
            committed_at = datetime.fromtimestamp(commit["timestamp"] / 1000, tz=timezone.utc)
            for action in actions:
                if "remove" in action:
                    raise ValueError(f"Le test attend une table append-only : {log}")
                if "add" not in action:
                    continue
                for row in pq.read_table(table / action["add"]["path"]).to_pylist():
                    sent_at = row["derniere_publication"]
                    if sent_at.tzinfo is None:
                        sent_at = sent_at.replace(tzinfo=timezone.utc)
                    latencies.append(round((committed_at - sent_at).total_seconds(), 3))
                    rows.append(row)
        total = sum(row[field] for row in rows)
        keys = [
            (row["window"]["start"], row["window"]["end"], row.get("product_id")) for row in rows
        ]
        if total != expected or len(keys) != len(set(keys)):
            raise AssertionError(f"{kind}: attendu {expected}, obtenu {total}, groupes uniques {len(set(keys))}/{len(keys)}")
        result["agregats"][kind] = {
            "attendu": expected, "obtenu": total, "groupes": len(rows),
            "doublons_de_groupes": len(keys) - len(set(keys)),
            "latence_mediane_s": round(statistics.median(latencies), 3),
            "latence_min_s": min(latencies), "latence_max_s": max(latencies),
        }
        if kind == "payments_5min":
            amount = sum((row["montant_valide"] for row in rows), Decimal("0"))
            expected_amount = Decimal(expected_payments) * Decimal("10.00")
            if amount != expected_amount:
                raise AssertionError(f"Montant attendu {expected_amount}, obtenu {amount}")
            result["agregats"][kind]["montant_valide"] = str(amount)

    for name in ("clicks_delta", "payments_delta"):
        entries = [item for item in progress if item.get("name") == name]
        run_ids = {item["runId"] for item in entries}
        late = sum(
            state.get("numRowsDroppedByWatermark", 0)
            for item in entries for state in item.get("stateOperators", [])
        )
        if (args.mode == "reprise" and len(run_ids) < 2) or late < 1:
            raise AssertionError(f"{name}: reprise ou rejet tardif non observé")
        result["progression"][name] = {
            "nombre_executions": len(run_ids),
            "messages_lus": sum(item["numInputRows"] for item in entries),
            "evenements_trop_tardifs_rejetes": late,
            "micro_lots_non_vides": [
                {
                    "batch_id": item["batchId"], "timestamp": item["timestamp"],
                    "lignes": item["numInputRows"],
                    "debit_traite_lignes_s": round(item["processedRowsPerSecond"], 2),
                    "duree_ms": item.get("durationMs", {}).get("triggerExecution"),
                }
                for item in entries if item["numInputRows"] > 0
            ],
        }
        if args.mode == "debits":
            bounds = [0]
            for phase in phases:
                bounds.append(bounds[-1] + phase["messages_envoyes"])
            cumulative = 0
            samples = [[], []]
            for item in entries:
                count = item["numInputRows"]
                for index in range(2):
                    if count and cumulative >= bounds[index] and cumulative + count <= bounds[index + 1]:
                        samples[index].append(item["processedRowsPerSecond"])
                cumulative += count
            if cumulative < bounds[-1] or any(not sample for sample in samples) or len(run_ids) != 1:
                raise AssertionError(f"{name}: phases ou exécution continue non observées")
            result["progression"][name]["debits_medians_par_phase_messages_s"] = {
                phase["phase"]: round(statistics.median(sample), 2)
                for phase, sample in zip(phases, samples)
            }
    output = Path(args.rapport)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
