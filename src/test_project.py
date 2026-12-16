import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default="donnees_brutes")
    parser.add_argument("--lakehouse", default="data/lakehouse")
    args = parser.parse_args()
    source = Path(args.source)
    resume = json.loads((source / "_resume.json").read_text(encoding="utf-8"))

    clients = pd.read_csv(source / "clients.csv")
    produits = pd.read_csv(source / "produits.csv")
    commandes = pd.read_csv(source / "commandes.csv")
    lignes = pd.read_csv(source / "lignes_commande.csv")
    paiements = pd.read_csv(source / "paiements.csv")

    assert clients["user_id"].is_unique
    assert produits["product_id"].is_unique
    assert set(commandes["user_id"].dropna()).issubset(set(clients["user_id"]))
    assert set(lignes["product_id"].dropna()).issubset(set(produits["product_id"]))

    amount_by_line = lignes.assign(montant=lignes["quantite"] * lignes["prix_unitaire"]).groupby("order_id")["montant"].sum().round(2)
    amount_by_order = (
        commandes.dropna(subset=["order_id", "montant"])
        .query("montant >= 0")
        .drop_duplicates("order_id")
        .set_index("order_id")["montant"]
        .round(2)
    )
    common = amount_by_line.index.intersection(amount_by_order.index)
    np.testing.assert_allclose(
        amount_by_line.loc[common].to_numpy(),
        amount_by_order.loc[common].to_numpy(),
        rtol=0,
        atol=0.02,
    )

    valid_command_ids = set(commandes.query("montant >= 0")["order_id"].dropna())
    valid_payment_ids = set(paiements.query("order_id in @valid_command_ids")["order_id"].dropna())
    assert len(valid_payment_ids) >= 0.98 * len(valid_command_ids)

    print(json.dumps({
        "resume": resume,
        "clients": len(clients),
        "produits": len(produits),
        "commandes": len(commandes),
        "lignes_commande": len(lignes),
        "paiements": len(paiements),
        "lakehouse_exists": Path(args.lakehouse).exists(),
        "checks": "ok",
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
