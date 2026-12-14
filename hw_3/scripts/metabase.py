import os

import requests
from pipeline import warehouse

EMAIL = "student@example.org"
PASSWORD = os.environ["MB_ADMIN_PASSWORD"]
READER = os.environ["BI_PASSWORD"]
SESSION = requests.Session()


def api(method, path, **body):
    response = SESSION.request(
        method, "http://metabase:3000/api/" + path, json=body or None, timeout=60
    )
    if not response.ok:
        raise RuntimeError(f"{path}: HTTP {response.status_code}")
    if response.content:
        return response.json()


def connect():
    props = api("GET", "session/properties")
    if not props.get("has-user-setup"):
        api(
            "POST",
            "setup",
            token=props["setup-token"],
            user={
                "email": EMAIL,
                "password": PASSWORD,
                "first_name": "Anime",
                "last_name": "Catalog",
            },
            prefs={"site_name": "Anime Catalog", "allow_tracking": False},
        )
    sid = api("POST", "session", username=EMAIL, password=PASSWORD)["id"]
    SESSION.headers["X-Metabase-Session"] = sid


def database():
    with warehouse() as db, db.cursor() as cur:
        cur.execute("select 1 from pg_roles where rolname='palette_reader'")
        if not cur.fetchone():
            cur.execute("create role palette_reader login password %s", (READER,))
        cur.execute("grant usage on schema mart to palette_reader")
        cur.execute("grant select on mart.palette_stats to palette_reader")
    name = "Anime warehouse"
    for db in api("GET", "database")["data"]:
        if db["name"] == name:
            return db["id"]
    return api(
        "POST",
        "database",
        name=name,
        engine="postgres",
        details={
            "host": "warehouse",
            "port": 5432,
            "dbname": "anime",
            "user": "palette_reader",
            "password": READER,
            "ssl": False,
            "schema-filters-type": "inclusion",
            "schema-filters-patterns": "mart",
        },
    )["id"]


TITLE = "Anime • баланс палитр"
COLORS = [
    "neutral",
    "blue",
    "red",
    "orange",
    "pink",
    "purple",
    "cyan",
    "yellow",
    "green",
    "unknown",
]
VALUES = [str(n) for n in range(10)]
PARAMS = [
    {
        "id": key,
        "slug": key,
        "name": name,
        "type": "string/=",
        "sectionId": "string",
        "values_source_type": "static-list",
        "values_source_config": {"values": values},
        "isMultiSelect": False,
    }
    for key, name, values in [
        ("color", "Доминирующий цвет", COLORS),
        ("diversity", "Число групп в палитре", VALUES),
    ]
]
SOURCE = """
from mart.palette_stats
where true
[[and dominant_color_group = {{color}}]]
[[and palette_diversity = cast({{diversity}} as integer)]]
"""
MATRIX = ",\n".join(
    f'coalesce(sum(image_count) filter (where palette_diversity = {n}), 0) as "{n}"'
    for n in VALUES
)
CARDS = [
    (
        "Изображения, шт.",
        "scalar",
        "select coalesce(sum(image_count), 0)" + SOURCE,
        {},
        (0, 0, 8, 3),
    ),
    (
        "Цветовых групп на изображение",
        "scalar",
        "select round(sum(palette_diversity * image_count) / nullif(sum(image_count),0), 2)"
        + SOURCE,
        {"scalar.decimals": 2},
        (8, 0, 8, 3),
    ),
    (
        "Со ссылкой на источник",
        "scalar",
        "select round(100.0 * sum(with_source_count) / nullif(sum(image_count),0), 2)"
        + SOURCE,
        {"scalar.suffix": " %", "scalar.decimals": 2},
        (16, 0, 8, 3),
    ),
    (
        "Доминирующий цвет, шт.",
        "bar",
        'select dominant_color_group as "Цвет", dominant_color_group as "Группа", sum(image_count) as "Изображения"'
        + SOURCE
        + "group by 1 order by 3 desc, 1",
        {
            "graph.show_values": True,
            "graph.show_legend": False,
            "stackable.stack_type": "stacked",
            "series_settings": {
                name: {"color": color}
                for name, color in zip(
                    COLORS,
                    [
                        "#929aaa",
                        "#497be0",
                        "#e05858",
                        "#f09a46",
                        "#ed84b0",
                        "#9861cc",
                        "#2fbccd",
                        "#f2c539",
                        "#47ab76",
                        "#525463",
                    ],
                )
            },
            "graph.dimensions": ["Цвет", "Группа"],
            "graph.metrics": ["Изображения"],
        },
        (0, 3, 12, 7),
    ),
    (
        "Разнообразие палитры, шт. изображений",
        "bar",
        'select palette_diversity::text as "Группы", sum(image_count) as "Изображения"'
        + SOURCE
        + "group by palette_diversity order by palette_diversity",
        {
            "graph.colors": ["#25a58d"],
            "graph.show_values": True,
            "graph.dimensions": ["Группы"],
            "graph.metrics": ["Изображения"],
            "graph.y_axis.title_text": "Изображения, шт.",
            "graph.x_axis.title_text": "Цветовые группы, шт.",
        },
        (12, 3, 12, 7),
    ),
    (
        "Доминирующий цвет × число групп в палитре, шт. изображений",
        "table",
        'select dominant_color_group as "Цвет", '
        + MATRIX
        + SOURCE
        + "group by 1 order by sum(image_count) desc, 1",
        {
            "table.column_formatting": [
                {
                    "columns": VALUES,
                    "type": "range",
                    "colors": ["#ffffff", "#8fc3ff", "#4f63cf"],
                    "min_type": "all",
                    "max_type": "all",
                }
            ]
        },
        (0, 10, 24, 10),
    ),
]


def provision():
    connect()
    db_id = database()
    dash_id = next(
        (d["id"] for d in api("GET", "dashboard") if d["name"] == TITLE), None
    )
    if not dash_id:
        dash_id = api("POST", "dashboard", name=TITLE)["id"]
    existing = {
        d["card"]["name"]: d
        for d in api("GET", f"dashboard/{dash_id}")["dashcards"]
        if d.get("card")
    }
    placements = []
    for i, (name, display, query, settings, (col, row, w, h)) in enumerate(CARDS, 1):
        tags = {
            p["id"]: {
                "id": p["id"],
                "name": p["id"],
                "display-name": p["name"],
                "type": "text",
            }
            for p in PARAMS
        }
        native = {"query": query, "template-tags": tags}
        payload = {
            "name": name,
            "display": display,
            "visualization_settings": settings,
            "dataset_query": {"type": "native", "database": db_id, "native": native},
        }
        prev = existing.get(name)
        card = (
            api("PUT", f"card/{prev['card_id']}", **payload)
            if prev
            else api("POST", "card", **payload)
        )
        mappings = [
            {
                "parameter_id": p["id"],
                "card_id": card["id"],
                "target": ["variable", ["template-tag", p["id"]]],
            }
            for p in PARAMS
        ]
        placements.append(
            {
                "id": prev["id"] if prev else -i,
                "card_id": card["id"],
                "col": col,
                "row": row,
                "size_x": w,
                "size_y": h,
                "parameter_mappings": mappings,
                "visualization_settings": {},
            }
        )
    dash = api("PUT", f"dashboard/{dash_id}", parameters=PARAMS, dashcards=placements)
    print(f"/dashboard/{dash_id}  ({len(dash['dashcards'])} cards)")


if __name__ == "__main__":
    provision()
