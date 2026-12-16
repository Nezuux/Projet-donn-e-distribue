"""
Exemple de départ (bonus Feast) : récupérer et contrôler les variables.

  python feast_projet.py historique   jointure à date (point-in-time) pour quelques (client, instant)
  python feast_projet.py controle ../donnees_brutes   recalcule une valeur à la main et la compare à Feast
  python feast_projet.py enligne      materialize puis lecture du magasin en ligne

À lancer depuis le dossier qui contient depot_feast/ et features/, avec le Python du venv Feast.
Adaptez les clients et les instants à vos données (voir _resume.json du générateur).
"""
import sys
from datetime import datetime, timezone
import pandas as pd
from feast import FeatureStore

store = FeatureStore(repo_path="depot_feast")
VARIABLES = ["features_client:user_clicks_24h", "features_client:user_orders_7d",
             "features_client:user_total_spend_30d", "features_client:user_avg_order_30d"]
UTC = timezone.utc

def historique():
    demandes = pd.DataFrame({
        "user_id": ["U000042", "U000042", "U000042", "U001234"],
        "event_timestamp": [datetime(2026, 11, 10, 9, 0, tzinfo=UTC), datetime(2026, 11, 10, 23, 59, tzinfo=UTC),
                            datetime(2026, 11, 11, 0, 0, tzinfo=UTC), datetime(2026, 11, 25, 15, 30, tzinfo=UTC)],
    })
    df = store.get_historical_features(entity_df=demandes, features=VARIABLES).to_df()
    print(df.sort_values(["user_id", "event_timestamp"]).to_string(index=False))

def controle(brut="donnees_brutes", client="U000042", instant="2026-11-25 15:30:00"):
    # Valeur connue à l'instant demandé = instantané de la fin de la veille : 30 jours se terminant la veille.
    t = pd.Timestamp(instant)
    fin = t.normalize() - pd.Timedelta(days=1)
    debut = fin - pd.Timedelta(days=29)
    c = pd.read_csv(f"{brut}/commandes.csv").drop_duplicates("order_id")
    c = c[(c.user_id == client) & (c.statut == "payee") & (c.montant > 0)]
    j = pd.to_datetime(c.date_commande).dt.normalize()
    attendu = round(c[(j >= debut) & (j <= fin)].montant.sum(), 2)
    df = store.get_historical_features(
        entity_df=pd.DataFrame({"user_id": [client], "event_timestamp": [t.tz_localize(UTC)]}),
        features=["features_client:user_total_spend_30d"]).to_df()
    feast = round(float(df["user_total_spend_30d"].iloc[0]), 2)
    print(f"{client}, dépenses 30 j connues le {instant} : à la main {attendu} ; Feast {feast} ; "
          f"{'IDENTIQUE' if abs(attendu - feast) < 0.01 else 'DIFFÉRENT'}")

def enligne():
    store.materialize(start_date=datetime(2026, 10, 1, tzinfo=UTC), end_date=datetime(2026, 12, 2, tzinfo=UTC))
    r = store.get_online_features(features=VARIABLES, entity_rows=[{"user_id": "U000042"}, {"user_id": "U001234"}])
    print(pd.DataFrame(r.to_dict()).to_string(index=False))

mode = sys.argv[1] if len(sys.argv) > 1 else "historique"
if mode == "controle":
    controle(*sys.argv[2:3])          # chemin des données brutes en option
else:
    {"historique": historique, "enligne": enligne}[mode]()
