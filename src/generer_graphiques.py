import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "docs" / "graphiques"
plt.rcParams["svg.fonttype"] = "none"
plt.rcParams["svg.hashsalt"] = "projet-donnees-distribuees"


def load(name):
    return json.loads((ROOT / "benchmarks" / name).read_text(encoding="utf-8"))


def bars(ax, labels, series, ylabel, title):
    positions = np.arange(len(labels))
    width = 0.75 / len(series)
    for index, (name, values) in enumerate(series):
        offset = (index - (len(series) - 1) / 2) * width
        columns = ax.bar(positions + offset, values, width, label=name)
        ax.bar_label(columns, fmt="%.3f", padding=3, fontsize=9)
    ax.set_xticks(positions)
    ax.set_xticklabels(labels)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.set_ylim(0, max(max(values) for _, values in series) * 1.25)
    if len(series) > 1:
        ax.legend()


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    batch = load("experiences_spark.json")["jeux"]
    keys = ("petit", "normal", "skew")
    labels = ("Petit\n5 037 lignes", "Normal\n500 000 lignes", "Skew\n500 000 lignes")
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), constrained_layout=True)
    for ax, title, variants in [
        (axes[0], "Agrégation", (("Référence", "agregation_reference"), ("Salée", "agregation_salee"))),
        (axes[1], "Jointure", (("Référence", "jointure_reference"), ("Broadcast", "jointure_broadcast"))),
    ]:
        series = [(name, [batch[key][variant]["mediane_s"] for key in keys]) for name, variant in variants]
        bars(ax, labels, series, "Temps médian (secondes)", title)
    fig.suptitle("Spark batch : médiane de 3 essais, données en cache")
    fig.savefig(OUTPUT / "spark_batch.svg", metadata={"Date": None})
    plt.close(fig)

    streaming = load("streaming_debits.json")
    phases = [item for item in streaming["production"] if item["phase"] in ("premier", "second")]
    if [phase["phase"] for phase in phases] != ["premier", "second"]:
        raise ValueError("Le rapport streaming doit contenir les deux phases dans l'ordre")
    phase_keys = [phase["phase"] for phase in phases]
    phase_labels = ("Phase 1\n60 secondes", "Phase 2\n60 secondes")
    progress = streaming["progression"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), constrained_layout=True)
    bars(axes[0], phase_labels, [
        ("Producteur", [phase["clics_par_seconde"] for phase in phases])
    ], "Clics uniques produits / s", "Débit du producteur")
    bars(axes[1], phase_labels, [
        ("Requête clics", [progress["clicks_delta"]["debits_medians_par_phase_messages_s"][p] for p in phase_keys]),
        ("Requête paiements", [progress["payments_delta"]["debits_medians_par_phase_messages_s"][p] for p in phase_keys]),
    ], "Messages lus / s", "Débit médian des micro-lots non vides")
    fig.suptitle("Streaming : deux charges avec Spark actif")
    fig.savefig(OUTPUT / "streaming_debits.svg", metadata={"Date": None})
    plt.close(fig)
    print(f"Graphiques écrits dans {OUTPUT}")


if __name__ == "__main__":
    main()
