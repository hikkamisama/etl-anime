import json
from collections import Counter

from metabase import CARDS, TITLE, api, connect
from pipeline import warehouse

SQL = """
select dominant_color_group, palette_diversity, image_count, total_tags, with_source_count
from mart.palette_stats
where (%(color)s is null or dominant_color_group = %(color)s)
  and (%(diversity)s is null or palette_diversity = %(diversity)s)
order by 1, 2
"""


def check(cur, dash, filters):
    args = {"color": None, "diversity": None, **filters}
    cur.execute(SQL, args)
    rows = cur.fetchall()
    size = sum(r[2] for r in rows)
    assert size > 0
    cur.execute(
        """select sum(image_count),
                      round(sum(image_count * palette_diversity) / sum(image_count), 2),
                      round(100.0 * sum(with_source_count) / sum(image_count), 2)
                   from ("""
        + SQL
        + ") as filtered",
        args,
    )
    expected = [float(v) for v in cur.fetchone()]
    cards = {d["card"]["name"]: d for d in dash["dashcards"]}
    data = []
    for name, *_ in CARDS:
        card = cards[name]
        targets = {p["parameter_id"]: p["target"] for p in card["parameter_mappings"]}
        params = [
            {"id": k, "type": "string/=", "value": [str(v)], "target": targets[k]}
            for k, v in filters.items()
        ]
        path = (
            f"dashboard/{dash['id']}/dashcard/{card['id']}/card/{card['card_id']}/query"
        )
        result = api("POST", path, parameters=params)
        assert result["status"] == "completed", name
        data.append(result["data"]["rows"])
    actual = [v[0][0] for v in data[:3]]
    assert actual == expected, (actual, expected)
    by_color, by_diversity = Counter(), Counter()
    for color, diversity, count, *_ in rows:
        by_color[color] += count
        by_diversity[str(diversity)] += count
    assert {c: v for c, _, v in data[3]} == by_color
    assert dict(data[4]) == by_diversity
    assert {(c, n): v for c, *counts in data[5] for n, v in enumerate(counts) if v} == {
        (c, n): v for c, n, v, _, _ in rows
    }
    return {
        "filters": filters,
        "sql_kpi": expected,
        "metabase_kpi": actual,
        "checked_cards": len(data),
        "sample_rows": rows[:5],
    }


if __name__ == "__main__":
    connect()
    dash_id = next(d["id"] for d in api("GET", "dashboard") if d["name"] == TITLE)
    dashboard = api("GET", f"dashboard/{dash_id}")
    with warehouse() as db, db.cursor() as cursor:
        tests = [
            check(cursor, dashboard, f)
            for f in [
                {},
                {"color": "blue"},
                {"diversity": 4},
                {"color": "blue", "diversity": 4},
            ]
        ]
        print(json.dumps({"query": SQL, "tests": tests}, indent=2))
