import unittest
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse_batch import bronze_table, silver_tables


class QualiteSilverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").appName("test-qualite").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_references_invalides_et_doublons(self):
        spark = self.spark
        clients = spark.createDataFrame([("U1",)], "user_id string")
        produits = spark.createDataFrame([("P1", "sport")], "product_id string, categorie string")
        event_schema = (
            "event_id string, user_id string, product_id string, session_id string, "
            "event_type string, event_ts string, ingestion_ts string, order_id string"
        )
        valid_event = ("E1", "U1", "P1", "S1", "view", "2026-10-01 10:00:00", "2026-10-01 10:00:01", None)
        interactions = spark.createDataFrame([
            valid_event, valid_event,
            ("E2", "U1", "P99999", "S1", "view", "2026-10-01 10:00:00", "2026-10-01 10:00:01", None),
            ("E3", "U1", "P1", "S1", "view", "2026-13-45 99:00:00", "2026-10-01 10:00:01", None),
        ], event_schema)
        commande_schema = (
            "order_id string, user_id string, montant double, statut string, "
            "date_commande string, nb_articles int"
        )
        valid_order = ("O1", "U1", 10.0, "payee", "2026-10-01 10:00:00", 1)
        commandes = spark.createDataFrame([
            valid_order, valid_order,
            ("O2", "U1", -1.0, "payee", "2026-10-01 10:00:00", 1),
            ("O3", "absent", 10.0, "payee", "2026-10-01 10:00:00", 1),
        ], commande_schema)
        payment_schema = "payment_id string, order_id string, montant double, statut string, date_paiement string"
        valid_payment = ("PAY1", "O1", 10.0, "valide", "2026-10-01 10:01:00")
        paiements = spark.createDataFrame([
            valid_payment, valid_payment,
            ("PAY2", "inconnu", 10.0, "valide", "2026-10-01 10:01:00"),
            ("PAY3", "O1", 11.0, "valide", "2026-10-01 10:01:00"),
        ], payment_schema)

        result = silver_tables(clients, produits, interactions, commandes, paiements)
        self.assertEqual([frame.count() for frame in result], [1, 2, 1, 2, 1, 2])
        self.assertEqual(result[0].select("categorie").first()[0], "sport")

    def test_metadata_bronze_garde_source_et_valeurs(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "entree.csv"
            path.write_text("id,valeur\n1,brut\n", encoding="utf-8")
            source = self.spark.read.option("header", True).csv(str(path))
            row = bronze_table(source, "entree").first()
            self.assertEqual((row["id"], row["valeur"]), ("1", "brut"))
            self.assertTrue(row["_source_fichier"].endswith("/entree.csv"))
            self.assertIsNotNone(row["_ingestion_bronze_ts"])
            with self.assertRaises(ValueError):
                bronze_table(source.withColumnRenamed("id", "_source_fichier"), "entree")


if __name__ == "__main__":
    unittest.main()
