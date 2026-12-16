CREATE KEYSPACE IF NOT EXISTS ecommerce
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE ecommerce;

CREATE TABLE IF NOT EXISTS interactions_by_user (
  user_id text,
  event_day date,
  event_ts timestamp,
  event_id text,
  session_id text,
  product_id text,
  event_type text,
  ingestion_ts timestamp,
  order_id text,
  PRIMARY KEY ((user_id), event_day, event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_day DESC, event_ts DESC);

CREATE TABLE IF NOT EXISTS interactions_by_product (
  product_id text,
  event_day date,
  event_ts timestamp,
  event_id text,
  user_id text,
  session_id text,
  event_type text,
  PRIMARY KEY ((product_id), event_day, event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_day DESC, event_ts DESC);
