import os
import unittest
from unittest.mock import Mock

from pipeline import download, warehouse


def page(*ids, count=3):
    response = Mock()
    response.json.return_value = {"items": [{"id": i} for i in ids], "count": count}
    return response


class DownloadTest(unittest.TestCase):
    def test_partial_pages(self):
        session = Mock()
        session.get.side_effect = [page(1, 2), page(3)]
        batch = download(session)
        self.assertEqual(len(batch), 2)
        self.assertEqual(
            session.get.call_args.kwargs["params"],
            {"rating": "safe", "limit": 100, "offset": 2},
        )

    def test_invalid_page_stops_download(self):
        for invalid in [page(2), page(3, count=4), page(), page(3, 4)]:
            session = Mock()
            session.get.side_effect = [page(1, 2), invalid]
            with self.assertRaises(ValueError):
                download(session)


@unittest.skipUnless(os.environ.get("WAREHOUSE_HOST"), "Requires PostgreSQL")
class ColorTest(unittest.TestCase):
    def test_hsv_boundaries(self):
        with warehouse() as db, db.cursor() as cur:
            cur.execute("select to_regprocedure('int.color_group(int,int,int)')")
            if not cur.fetchone()[0]:
                self.skipTest("Run the catalog DAG first")
            for rgb, group in [
                ((None, None, None), "unknown"),
                ((0, 0, 0), "neutral"),
                ((100, 86, 86), "neutral"),
                ((100, 85, 85), "red"),
                ((240, 217, 204), "orange"),
                ((255, 0, 0), "red"),
                ((240, 60, 0), "orange"),
                ((240, 180, 0), "yellow"),
                ((180, 240, 0), "green"),
                ((0, 240, 180), "cyan"),
                ((0, 180, 240), "blue"),
                ((60, 0, 240), "purple"),
                ((180, 0, 240), "pink"),
                ((240, 0, 60), "red"),
            ]:
                with self.subTest(rgb=rgb):
                    cur.execute("select int.color_group(%s,%s,%s)", rgb)
                    self.assertEqual(cur.fetchone()[0], group)
