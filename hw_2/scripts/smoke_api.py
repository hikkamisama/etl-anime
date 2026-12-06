import json
from datetime import UTC, datetime

from pipeline import warehouse
from psycopg2.extras import RealDictCursor
from smoke_test import api, run


def main():
    prefix = "api_" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f")
    first = {"offset": 200, "limit": 3, "batch_id": prefix + "_200"}
    second = {"offset": 203, "limit": 3, "batch_id": prefix + "_203"}
    api("PATCH", "/dags/anime_catalog", json={"is_paused": False})
    a = run("api_200", first)
    b = run("api_203", second)
    repeat = run("api_203_repeat", second)
    assert b["metrics"] == repeat["metrics"], "API batch replay changed data"
    with (
        warehouse() as connection,
        connection.cursor(cursor_factory=RealDictCursor) as cursor,
    ):
        cursor.execute(
            """SELECT batch_id, request_params, row_count, input_sha256, status
                          FROM etl.batches WHERE batch_id IN (%s, %s) ORDER BY batch_id""",
            (first["batch_id"], second["batch_id"]),
        )
        batches = [dict(row) for row in cursor.fetchall()]
    assert len(batches) == 2
    for batch, conf in zip(batches, (first, second)):
        assert batch["request_params"] == {
            "offset": conf["offset"],
            "limit": 3,
            "rating": "safe",
        }
        assert batch["row_count"] == 3 and batch["status"] == "completed"
    print(
        json.dumps(
            {"result": "passed", "runs": [a, b, repeat], "batches": batches},
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
