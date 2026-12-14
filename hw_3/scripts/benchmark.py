import json
from statistics import median
from time import perf_counter

from pipeline import warehouse

AGGREGATE = """
select dominant_color_group, palette_diversity, count(*) as image_count,
       sum(tag_count) as total_tags, count(*) filter (where has_source) as with_source_count
from {}
group by 1,2 order by 1,2
"""
QUERIES = {
    "before": AGGREGATE.format("int.image_features"),
    "after": AGGREGATE.format("int.image_colors"),
}


def benchmark(cur):
    cur.execute("set transaction isolation level repeatable read")
    cur.execute("analyze ods.images")
    cur.execute("analyze int.image_colors")
    cur.execute(
        "select count(*),sum(jsonb_array_length(color_palette)) from ods.images"
    )
    images, colors = cur.fetchone()
    cur.execute("select * from mart.palette_stats order by 1,2")
    expected = cur.fetchall()
    assert images and expected

    for sql in QUERIES.values():
        cur.execute(sql)
        assert cur.fetchall() == expected
    report = {
        "images": images,
        "palette_elements": colors,
        "groups": len(expected),
        "results_equal": True,
    }
    for name, query in QUERIES.items():
        report[name] = {
            "sql": query,
            "execution_ms": [],
            "shared_hit_blocks": [],
            "shared_read_blocks": [],
        }
    for i in range(5):
        order = QUERIES if i % 2 == 0 else reversed(QUERIES)
        for name in order:
            cur.execute("explain (analyze, buffers, format json) " + QUERIES[name])
            plan = cur.fetchone()[0][0]
            series = report[name]
            series["execution_ms"].append(plan["Execution Time"])
            series["shared_hit_blocks"].append(plan["Plan"]["Shared Hit Blocks"])
            series["shared_read_blocks"].append(plan["Plan"]["Shared Read Blocks"])
            if i == 0:
                series["example_plan"] = plan
    for name in QUERIES:
        report[name]["median_ms"] = median(report[name]["execution_ms"])
    start = perf_counter()
    cur.execute("""create temporary table features_copy on commit drop as
                   select f.*, null::text as previous_color_group, null::int as previous_diversity
                   from int.image_features f""")
    cur.execute("create unique index on features_copy(image_id)")
    report["temp_table_and_index_ms"] = round((perf_counter() - start) * 1000, 3)
    cur.execute("select pg_total_relation_size('int.image_colors')")
    report["persisted_bytes"] = cur.fetchone()[0]
    return report


if __name__ == "__main__":
    with warehouse() as db, db.cursor() as cursor:
        print(json.dumps(benchmark(cursor), indent=2))
