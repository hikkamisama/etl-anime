import copy
import json
import unittest

from pipeline import PROJECT, checked_id, checksum, timestamp, validate_records


class InputContractTest(unittest.TestCase):
    def setUp(self):
        self.batch = json.loads((PROJECT / "sample_data/batch_a.json").read_text())
        self.rows = self.batch["pages"][0]["items"]

    def test_real_sample_is_valid(self):
        self.assertEqual(validate_records(self.rows), 100)

    def test_b_contains_new_and_changed_ids(self):
        b = json.loads((PROJECT / "sample_data/batch_b.json").read_text())
        new = {r["id"]: r for p in b["pages"] for r in p["items"]}
        old = {r["id"]: r for r in self.rows}
        self.assertEqual(len(new.keys() - old.keys()), 10)
        self.assertEqual(sum(new[k] != r for k, r in old.items()), 2)

    def test_bad_batch_has_three_independent_violations(self):
        bad = json.loads((PROJECT / "sample_data/batch_bad.json").read_text())
        with self.assertRaisesRegex(ValueError, "3 violations"):
            validate_records(bad["pages"][0]["items"])

    def test_duplicates_fail_instead_of_being_dropped(self):
        with self.assertRaisesRegex(ValueError, "duplicate id"):
            validate_records(self.rows + [self.rows[0]])

    def test_integer_contract_excludes_bool_and_bigint_overflow(self):
        for value in (True, 2**63, 0, "123", None):
            row = dict(self.rows[0], id=value)
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "positive bigint"),
            ):
                validate_records([row])

    def test_palette_does_not_accept_boolean_channels(self):
        row = dict(self.rows[0], color_palette=[[True, 1, 2]])
        with self.assertRaisesRegex(ValueError, "RGB palette"):
            validate_records([row])

    def test_missing_optional_values_are_allowed(self):
        validate_records(
            [{"id": 1, "url": "https://example.org/a.png", "rating": "safe"}]
        )

    def test_hw2_rejects_whitespace_in_url(self):
        for value in (
            "https://example.org/a b.png",
            " https://example.org/a.png",
            "https://example.org/\ta.png",
            "https://example.org/\u00a0a.png",
        ):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "invalid image URL"),
            ):
                validate_records([dict(self.rows[0], url=value)])

    def test_checksum_is_order_independent_but_content_sensitive(self):
        self.assertEqual(checksum({"a": 1, "b": 2}), checksum({"b": 2, "a": 1}))
        changed = copy.deepcopy(self.batch)
        changed["pages"][0]["items"][0]["artist_name"] = "Changed"
        self.assertNotEqual(checksum(self.batch), checksum(changed))

    def test_batch_id_cannot_be_a_path_or_sql(self):
        for value in ("../a", "a' OR true --", "", "x" * 101):
            with self.subTest(value=value), self.assertRaises(ValueError):
                checked_id(value)

    def test_timestamp_requires_timezone(self):
        with self.assertRaises(ValueError):
            timestamp("2026-01-01T00:00:00")


if __name__ == "__main__":
    unittest.main()
