import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import psycopg2
from pipeline import PROJECT, activate_batch, register_batch, validate_raw, warehouse
from psycopg2 import sql


@unittest.skipUnless(os.environ.get("WAREHOUSE_HOST"), "Run inside the Compose stack")
class BatchGuardsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.original_db = os.environ["WAREHOUSE_DB"]
        cls.test_db = "anime_guard_test_" + uuid.uuid4().hex[:12]
        cls.admin = psycopg2.connect(
            host=os.environ["WAREHOUSE_HOST"],
            port=os.environ.get("WAREHOUSE_PORT", "5432"),
            dbname=cls.original_db,
            user=os.environ["WAREHOUSE_USER"],
            password=os.environ["WAREHOUSE_PASSWORD"],
        )
        cls.admin.autocommit = True
        with cls.admin.cursor() as cursor:
            cursor.execute(
                sql.SQL("CREATE DATABASE {}").format(sql.Identifier(cls.test_db))
            )
        os.environ["WAREHOUSE_DB"] = cls.test_db
        with warehouse() as connection, connection.cursor() as cursor:
            cursor.execute((PROJECT / "sql/001_init.sql").read_text())

    @classmethod
    def tearDownClass(cls):
        os.environ["WAREHOUSE_DB"] = cls.original_db
        with cls.admin.cursor() as cursor:
            cursor.execute(
                sql.SQL("DROP DATABASE {}").format(sql.Identifier(cls.test_db))
            )
        cls.admin.close()

    def setUp(self):
        with warehouse() as connection, connection.cursor() as cursor:
            cursor.execute(
                "TRUNCATE etl.batch_attempts, raw.image_batches, etl.batches"
            )

    def register(self, letter):
        return register_batch(
            {"source": "sample", "sample_file": f"batch_{letter}.json"},
            "test_" + letter,
        )

    def test_api_replay_reuses_raw_and_rejects_changed_selection(self):
        params = {"offset": 200, "limit": 3, "rating": "safe"}
        envelope = {
            "batch_id": "api_selection",
            "source": "nekos_api_safe",
            "observed_at": "2026-12-01T00:00:00Z",
            "request_params": params,
            "pages": [{"items": [{"id": 42}], "count": 1}],
        }
        conf = {"batch_id": "api_selection", "offset": 200, "limit": 3}
        with patch("pipeline.fetch_api", return_value=envelope) as fetch:
            self.assertEqual(register_batch(conf, "run_1"), "api_selection")
            self.assertEqual(register_batch(conf, "run_2"), "api_selection")
            fetch.assert_called_once_with("api_selection", params)
            for change in ({"offset": 201}, {"limit": 4}):
                with self.assertRaisesRegex(ValueError, "different offset/limit"):
                    register_batch(dict(conf, **change), "run_3")
            self.assertEqual(fetch.call_count, 1)

    def test_sample_file_is_not_restricted_to_demo_names(self):
        value = json.loads((PROJECT / "sample_data/batch_a.json").read_text())
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sample_data").mkdir()
            (root / "sample_data/custom.json").write_text(json.dumps(value))
            with patch("pipeline.PROJECT", root):
                self.assertEqual(
                    register_batch(
                        {"source": "sample", "sample_file": "custom.json"}, "test"
                    ),
                    "demo_a",
                )

    def test_sample_path_cannot_escape_input_directory(self):
        with self.assertRaisesRegex(ValueError, "inside sample_data"):
            register_batch({"source": "sample", "sample_file": "../.env"}, "test")

    def complete(self, batch_id):
        with warehouse() as connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE etl.batches SET status='completed' WHERE batch_id=%s",
                (batch_id,),
            )

    def test_registration_is_idempotent(self):
        self.register("a")
        self.register("a")
        with warehouse() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM raw.image_batches")
            self.assertEqual(cursor.fetchone()[0], 1)

    def test_same_id_cannot_be_replaced_with_different_input(self):
        self.register("a")
        value = json.loads((PROJECT / "sample_data/batch_a.json").read_text())
        value["pages"][0]["items"][0]["artist_name"] = "Changed input"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sample_data").mkdir()
            (root / "sample_data/batch_a.json").write_text(json.dumps(value))
            with (
                patch("pipeline.PROJECT", root),
                self.assertRaisesRegex(ValueError, "different input"),
            ):
                self.register("a")

    def test_unfinished_publication_blocks_next_batch(self):
        a, b = self.register("a"), self.register("b")
        self.assertTrue(activate_batch(a))
        with self.assertRaisesRegex(ValueError, "Finish incomplete batch"):
            activate_batch(b)
        self.assertTrue(
            activate_batch(a), "The interrupted batch must remain retryable"
        )
        self.complete(a)
        self.assertTrue(activate_batch(b))

    def test_unseen_old_batch_cannot_roll_back_watermark(self):
        a, b = self.register("a"), self.register("b")
        activate_batch(b)
        self.complete(b)
        with self.assertRaisesRegex(ValueError, "Late batch"):
            activate_batch(a)

    def test_completed_old_batch_is_a_no_op(self):
        a, b = self.register("a"), self.register("b")
        activate_batch(a)
        self.complete(a)
        activate_batch(b)
        self.complete(b)
        self.assertFalse(activate_batch(a))

    def test_rejected_input_stays_in_raw_and_does_not_block_good_batch(self):
        bad = self.register("bad")
        with self.assertRaisesRegex(ValueError, "Data quality failed"):
            validate_raw(bad)
        with warehouse() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT status, error FROM etl.batches WHERE batch_id=%s", (bad,)
            )
            status, error = cursor.fetchone()
            self.assertEqual(status, "rejected")
            self.assertIn("3 violations", error)
            cursor.execute(
                "SELECT count(*) FROM raw.image_batches WHERE batch_id=%s", (bad,)
            )
            self.assertEqual(cursor.fetchone()[0], 1)
        self.assertTrue(activate_batch(self.register("a")))


if __name__ == "__main__":
    unittest.main()
