CREATE DATABASE IF NOT EXISTS ecommerce;

CREATE TABLE IF NOT EXISTS clients (
  user_id STRING PRIMARY KEY,
  date_inscription DATE NOT NULL,
  ville STRING NOT NULL,
  segment STRING NOT NULL
);

CREATE TABLE IF NOT EXISTS commandes (
  order_id STRING PRIMARY KEY,
  user_id STRING NOT NULL,
  montant DECIMAL(12,2) NOT NULL CHECK (montant >= 0),
  statut STRING NOT NULL,
  date_commande TIMESTAMP NOT NULL,
  nb_articles INT NOT NULL CHECK (nb_articles > 0)
);

CREATE TABLE IF NOT EXISTS paiements (
  payment_id STRING PRIMARY KEY,
  order_id STRING NOT NULL UNIQUE REFERENCES commandes(order_id),
  montant DECIMAL(12,2) NOT NULL CHECK (montant >= 0),
  statut STRING NOT NULL,
  moyen STRING NOT NULL,
  date_paiement TIMESTAMP NOT NULL
);
