"""Déclarations Feast : l'entité client et la vue de ses variables."""
from datetime import timedelta
from feast import Entity, FeatureView, Field, FileSource
from feast.types import Float64, Int64

client = Entity(name="client", join_keys=["user_id"], description="Un client de la boutique")

source_client = FileSource(
    name="features_client_source",
    path="../features/features_client.parquet",      # relatif à ce dossier
    timestamp_field="event_timestamp",                # QUAND la valeur est connue
)

features_client = FeatureView(
    name="features_client",
    entities=[client],
    ttl=timedelta(days=2),                            # au-delà : valeur nulle
    schema=[
        Field(name="user_clicks_24h", dtype=Int64),
        Field(name="user_orders_7d", dtype=Int64),
        Field(name="user_total_spend_30d", dtype=Float64),
        Field(name="user_avg_order_30d", dtype=Float64),
    ],
    online=True,
    source=source_client,
)
