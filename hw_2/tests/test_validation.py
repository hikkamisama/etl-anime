"""HTTP(S) URL and RGB field validation."""

import unittest

from anime_validation import rgb_valid, valid_url


class SharedValidationTest(unittest.TestCase):
    def test_http_urls(self):
        for value in (
            "https://example.org/a.png",
            "http://localhost:8000/image",
            "https://example.org/a%20b.png",
        ):
            with self.subTest(value=value):
                self.assertTrue(valid_url(value))

    def test_invalid_urls(self):
        for value in (
            None,
            42,
            False,
            [],
            "",
            "/relative.png",
            "ftp://example.org/a",
            "https:///missing-host",
            "https://[broken-ipv6/a",
        ):
            with self.subTest(value=value):
                self.assertFalse(valid_url(value))

    def test_url_predicate_allows_spaces_in_path(self):
        self.assertTrue(valid_url("https://example.org/a b.png"))

    def test_rgb_boundaries(self):
        for value in ([0, 0, 0], [255, 255, 255], [78, 127, 142]):
            with self.subTest(value=value):
                self.assertTrue(rgb_valid(value))

    def test_invalid_rgb_types_and_ranges(self):
        for value in (
            None,
            "0,0,0",
            (0, 0, 0),
            [],
            [0, 0],
            [0, 0, 0, 0],
            [-1, 0, 0],
            [256, 0, 0],
            [True, 0, 0],
            [0.0, 0, 0],
            ["0", 0, 0],
        ):
            with self.subTest(value=value):
                self.assertFalse(rgb_valid(value))


if __name__ == "__main__":
    unittest.main()
