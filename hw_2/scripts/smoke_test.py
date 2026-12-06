import ast
import json
import os
import re
import sys
import time
from datetime import UTC, datetime
from urllib.parse import quote

import requests
from pipeline import collect_metrics, warehouse
from psycopg2.extras import RealDictCursor

BASE = "http://airflow-webserver:8080/api/v1"
SESSION = requests.Session()
SESSION.auth = (os.environ["AIRFLOW_ADMIN_USER"], os.environ["AIRFLOW_ADMIN_PASSWORD"])


def api(method, path, **kwargs):
    response = SESSION.request(method, BASE + path, timeout=30, **kwargs)
    response.raise_for_status()
    return response.json()


def readable_log(content):
    if isinstance(content, str):
        try:
            parsed = ast.literal_eval(content)
            if isinstance(parsed, list) and all(
                isinstance(p, (list, tuple)) and len(p) == 2 for p in parsed
            ):
                content = "\n".join(str(p[1]) for p in parsed)
        except (ValueError, SyntaxError):
            pass
    return re.sub(r"\x1b\[[0-9;]*m", "", str(content))


def run(suffix, conf, expected="success"):
    run_id = "evidence_" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f") + "_" + suffix
    api(
        "POST", "/dags/anime_catalog/dagRuns", json={"dag_run_id": run_id, "conf": conf}
    )
    print(f"Waiting for {suffix}: {run_id}", file=sys.stderr, flush=True)
    path = "/dags/anime_catalog/dagRuns/" + quote(run_id, safe="")
    deadline = time.monotonic() + 900
    while time.monotonic() < deadline:
        result = api("GET", path)
        if result["state"] in {"success", "failed"}:
            break
        time.sleep(3)
    else:
        raise TimeoutError(f"DAG run timed out: {run_id}")
    tasks = api("GET", path + "/taskInstances")["task_instances"]
    states = {t["task_id"]: t["state"] for t in tasks}
    print(f"{suffix}: {result['state']} {states}", file=sys.stderr, flush=True)
    if result["state"] != expected:
        raise AssertionError(f"Unexpected DAG state: {result['state']}; {states}")
    entry = {
        "run_id": run_id,
        "conf": conf,
        "state": result["state"],
        "tasks": states,
        "start_date": result["start_date"],
        "end_date": result["end_date"],
    }
    entry["rendered_fields"] = {
        task["task_id"]: api("GET", path + "/taskInstances/" + task["task_id"])[
            "rendered_fields"
        ]
        for task in tasks
        if task["state"] in {"success", "failed"}
    }
    logs = {}
    for task in tasks:
        if task["state"] in {"success", "failed"}:
            response = SESSION.get(
                BASE
                + path
                + "/taskInstances/"
                + task["task_id"]
                + "/logs/"
                + str(task["try_number"]),
                params={"full_content": "true"},
                headers={"Accept": "application/json"},
                timeout=30,
            )
            response.raise_for_status()
            logs[task["task_id"]] = readable_log(response.json().get("content", ""))
    entry["logs"] = logs
    entry["metrics"] = collect_metrics()
    return entry


def main():
    with warehouse() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT 1 FROM etl.batches WHERE status='completed' AND batch_id <> 'demo_a'"
        )
        if cursor.fetchone():
            raise RuntimeError(
                "Use a fresh HW2 Compose project for the A -> B acceptance sequence; existing data is preserved."
            )
    api("PATCH", "/dags/anime_catalog", json={"is_paused": False})
    a_params = {"source": "sample", "sample_file": "batch_a.json"}
    b_params = {"source": "sample", "sample_file": "batch_b.json"}
    bad_params = {"source": "sample", "sample_file": "batch_bad.json"}
    a = run("a", a_params)
    assert a["metrics"]["ods_rows"] == 100 and a["metrics"]["history_rows"] == 100, a[
        "metrics"
    ]
    b = run("b", b_params)
    assert b["metrics"]["ods_rows"] == 110 and b["metrics"]["history_rows"] == 112, b[
        "metrics"
    ]
    repeat = run("b_repeat", b_params)
    assert b["metrics"] == repeat["metrics"], "Replay changed raw, ODS or SCD2"
    old_repeat = run("a_repeat_after_b", a_params)
    assert b["metrics"] == old_repeat["metrics"], (
        "Older completed batch rolled back ODS"
    )
    bad = run("bad", bad_params, expected="failed")
    assert bad["tasks"]["check_raw"] == "failed", bad["tasks"]
    assert bad["tasks"]["update_ods"] == "upstream_failed", bad["tasks"]
    for key in ("ods_rows", "ods_checksum", "history_rows", "history_checksum"):
        assert bad["metrics"][key] == b["metrics"][key], (
            "Bad batch modified published data"
        )
    with (
        warehouse() as connection,
        connection.cursor(cursor_factory=RealDictCursor) as cursor,
    ):
        cursor.execute(
            "SELECT batch_id,request_params,status,row_count,input_sha256,observed_at FROM etl.batches ORDER BY observed_at"
        )
        batches = [dict(row) for row in cursor.fetchall()]
        cursor.execute("""SELECT image_id, artist_name, tags, valid_from, valid_to, is_current
            FROM ods.image_history WHERE image_id IN (29813,253) ORDER BY image_id,valid_from""")
        history = [dict(row) for row in cursor.fetchall()]
    report = {
        "checked_at": datetime.now(UTC).isoformat(),
        "runs": [a, b, repeat, old_repeat, bad],
        "batches": batches,
        "scd2_examples": history,
        "result": "passed",
    }
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
