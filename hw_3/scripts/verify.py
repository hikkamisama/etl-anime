import json
import os
import subprocess
import sys
import uuid
from pathlib import Path
from unittest.mock import patch

from pipeline import (
    PROJECT,
    activate_batch,
    collect_metrics,
    finish_batch,
    register_batch,
    run_dbt,
    validate_raw,
    warehouse,
)
from psycopg2 import sql

sys.path.insert(0, str(PROJECT / "scripts"))
from smoke_test import run

REPORTS = Path("/tmp/verification")


def snapshot():
    with warehouse() as db, db.cursor() as cur:
        cur.execute("""select dominant_color_group, palette_diversity, image_count,
                       total_tags, with_source_count, xmin::text
                       from mart.palette_stats order by 1,2""")
        groups = {
            f"{c}/{n}": [count, tags, sources, xid]
            for c, n, count, tags, sources, xid in cur.fetchall()
        }
        cur.execute("""select dominant_color_group, palette_diversity, count(*),
                       sum(tag_count), count(*) filter (where has_source)
                       from int.image_features group by 1,2 order by 1,2""")
        baseline = {
            f"{c}/{n}": [count, tags, sources]
            for c, n, count, tags, sources in cur.fetchall()
        }
        assert baseline == {k: v[:3] for k, v in groups.items()}, (
            "Full recomputation differs"
        )
        return groups


def check_replay():
    with warehouse() as db, db.cursor() as cur:
        cur.execute("""select batch_id, source from etl.batches
                       where status='completed' and
                       (source='nekos_api_safe_full' or batch_id='demo_b')
                       order by observed_at desc limit 1""")
        batch_id, source = cur.fetchone()
    conf = {"batch_id": batch_id, "source": "catalog"}
    if source != "nekos_api_safe_full":
        conf.update(source="sample", sample_file="batch_b.json")
    before = snapshot()
    metrics = collect_metrics()
    replay = run("verify_replay", conf)
    assert replay["metrics"] == metrics and snapshot() == before, "Replay changed data"
    print(f"Replay OK: {metrics['ods_rows']} images, {len(before)} groups, no rewrites")


def check_increment():
    previous = {}
    for i, letter in enumerate("abcc"):
        run_id = f"verify_{i}"
        conf = {"source": "sample", "sample_file": f"batch_{letter}.json"}
        batch = register_batch(conf, run_id)
        validate_raw(batch)
        activate_batch(batch)
        run_dbt(batch, "build", "*")
        metrics = finish_batch(batch, run_id)
        groups = snapshot()
        assert metrics["ods_rows"] == [100, 110, 110, 110][i]
        if i == 2:
            assert previous["cyan/4"][0] == 1 and "cyan/4" not in groups
            assert groups["blue/4"][0] == previous["blue/4"][0] + 1
            assert all(
                groups[k] == v
                for k, v in previous.items()
                if k not in ("cyan/4", "blue/4")
            )
        if i == 3:
            assert groups == previous, "Repeat C rewrote groups"
        changed = sum(previous.get(k) != v for k, v in groups.items())
        print(
            f"{batch}: {len(groups)} groups, {changed} written, {sorted(previous.keys() - groups.keys())} removed"
        )
        previous = groups


def check_demo():
    name = "demo_" + uuid.uuid4().hex
    with warehouse(autocommit=True) as admin, admin.cursor() as cur:
        cur.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
        try:
            with patch.dict(
                os.environ,
                WAREHOUSE_DB=name,
                DBT_TARGET_PATH="/tmp/target",
                DBT_LOG_PATH="/tmp/logs",
            ):
                with warehouse() as db, db.cursor() as init:
                    init.execute((PROJECT / "sql/001_init.sql").read_text())
                check_increment()
        finally:
            cur.execute(sql.SQL("drop database {}").format(sql.Identifier(name)))


def report(script):
    result = subprocess.check_output(
        [sys.executable, str(Path(__file__).with_name(script + ".py"))]
    )
    data = json.loads(result)
    (REPORTS / (script + ".json")).write_bytes(result)
    return data


if __name__ == "__main__":
    REPORTS.mkdir(exist_ok=True)
    subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", str(PROJECT / "tests")],
        check=True,
    )
    check_demo()
    check_replay()
    bi = report("check_bi")
    print(f"Metabase OK: {len(bi['tests'])} filter combinations")
    plans = report("benchmark")
    print(
        f"Aggregation: {plans['before']['median_ms']} → {plans['after']['median_ms']} ms"
    )
    print(f"Verification passed. Reports: {REPORTS}")
