import unittest
from unittest.mock import patch

from pipeline import api_params, fetch_api


class ApiSelectionTest(unittest.TestCase):
    def test_defaults(self):
        self.assertEqual(api_params({}), {"offset": 0, "limit": 100, "rating": "safe"})

    def test_invalid_selection(self):
        for field, values in (
            ("offset", [-1, True, 1.5, "100", None]),
            ("limit", [0, -1, 101, False, 2.5, "10", None]),
        ):
            for value in values:
                with (
                    self.subTest(field=field, value=value),
                    self.assertRaisesRegex(ValueError, field),
                ):
                    api_params({field: value})

    def test_one_request_for_exact_nonzero_offset_and_limit(self):
        params = api_params({"offset": 250, "limit": 2})
        payload = {"items": [{"id": 10}, {"id": 11}], "count": 1000}
        with patch("pipeline.requests.Session") as factory:
            session = factory.return_value.__enter__.return_value
            session.get.return_value.json.return_value = payload
            batch = fetch_api("api_page", params)
            session.get.assert_called_once_with(
                "https://api.nekosapi.com/v4/images",
                params=params,
                timeout=(10, 30),
            )
        self.assertEqual(batch["pages"], [payload])
        self.assertEqual(batch["request_params"], params)

    def test_api_cannot_exceed_requested_limit(self):
        with patch("pipeline.requests.Session") as factory:
            session = factory.return_value.__enter__.return_value
            session.get.return_value.json.return_value = {"items": [{}, {}]}
            with self.assertRaisesRegex(ValueError, "ignored page limit"):
                fetch_api("api_page", api_params({"limit": 1}))
