import sys
import time

import requests
from pipeline import PROJECT, warehouse

sys.path.insert(0, str(PROJECT / "scripts"))
from smoke_test import api, run


def initialize(mode):
    if mode == "catalog":
        conf = {"source": mode, "batch_id": "initial_catalog"}
        condition = "source='nekos_api_safe_full'"
    elif mode == "sample":
        conf = {"source": mode, "sample_file": "batch_b.json"}
        condition = "batch_id='demo_b' or source='nekos_api_safe_full'"
    else:
        raise ValueError("CATALOG_MODE must be catalog or sample")

    with warehouse() as db, db.cursor() as cur:
        cur.execute(f"""select batch_id, row_count from etl.batches
                        where status='completed' and ({condition})
                          and to_regclass('mart.palette_stats') is not null
                        order by observed_at desc limit 1""")
        ready = cur.fetchone()
        if ready:
            print(f"Using published batch {ready[0]} ({ready[1]} images)")
            return

    for attempt in range(60):
        try:
            api("PATCH", "/dags/anime_catalog", json={"is_paused": False})
            break
        except requests.HTTPError as error:
            if error.response.status_code != 404 or attempt == 59:
                raise
            time.sleep(2)
    result = run("initial_catalog", conf)
    print(f"Catalog ready: {result['metrics']['ods_rows']} images")


if __name__ == "__main__":
    initialize(sys.argv[1])
