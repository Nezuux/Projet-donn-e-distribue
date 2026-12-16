import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ingest_datastores import cassandra_load


class CassandraLoadTest(unittest.TestCase):
    def test_lit_tous_les_fichiers_et_compte_les_invalides(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / "clients.csv").write_text("user_id\nU1\n", encoding="utf-8")
            (source / "produits.csv").write_text("product_id\nP1\n", encoding="utf-8")
            interactions = source / "interactions"
            interactions.mkdir()
            fields = [
                "event_id", "user_id", "product_id", "session_id", "event_type",
                "event_ts", "ingestion_ts", "order_id",
            ]
            valid = ["E1", "U1", "P1", "S1", "view", "2026-10-01 10:00:00", "2026-10-01 10:00:01", ""]
            for name, rows in [
                ("part-00000.csv", [valid]),
                ("part-00001.csv", [
                    ["E2", *valid[1:]],
                    ["E3", "U1", "absent", *valid[3:]],
                    ["E4", *valid[1:6], "invalide", ""],
                ]),
            ]:
                with (interactions / name).open("w", newline="", encoding="utf-8") as file:
                    writer = csv.writer(file)
                    writer.writerow(fields)
                    writer.writerows(rows)
            with patch("cassandra.cluster.Cluster") as cluster, patch(
                "cassandra.concurrent.execute_concurrent_with_args"
            ) as execute:
                result = cassandra_load(source, "localhost", "essai")
            self.assertEqual(result["lignes_lues"], 4)
            self.assertEqual(result["lignes_invalides"], 2)
            self.assertEqual(result["lignes_acceptees_avec_doublons"], 2)
            self.assertEqual(execute.call_count, 2)
            cluster.return_value.shutdown.assert_called_once()


if __name__ == "__main__":
    unittest.main()
