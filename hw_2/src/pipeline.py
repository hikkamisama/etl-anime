import hashlib
import json
import logging
import os
import re
import subprocess
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import psycopg2
import requests
from psycopg2.extras import Json, RealDictCursor, execute_values
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from anime_validation import rgb_valid, valid_url

LOGGER = logging.getLogger(__name__)
PROJECT = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parents[1]))
ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,100}\Z")
LOCK_ID = 7262042


def checked_id(value):
    if not isinstance(value, str) or not ID_PATTERN.fullmatch(value):
        raise ValueError("batch_id must contain 1–100 ASCII letters, digits, _ or -")
    return value


def timestamp(value):
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise ValueError("observed_at requires a timezone")
    return result


def checksum(value):
    serialized = json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return hashlib.sha256(serialized.encode()).hexdigest()


def validate_records(records):
    errors, seen = [], set()
    if not records:
        errors.append("empty batch")
    for position, row in enumerate(records):
        prefix = f"row {position}"
        if not isinstance(row, dict):
            errors.append(f"{prefix}: object required")
            continue
        image_id = row.get("id")
        if type(image_id) is not int or not 0 < image_id <= 9223372036854775807:
            errors.append(f"{prefix}: id must be a positive bigint")
        elif image_id in seen:
            errors.append(f"{prefix}: duplicate id={image_id}")
        else:
            seen.add(image_id)
        image_url = row.get("url")
        if not valid_url(image_url) or any(c.isspace() for c in image_url):
            errors.append(f"{prefix}: invalid image URL")
        if row.get("rating") != "safe":
            errors.append(f"{prefix}: rating must be safe")
        tags = row.get("tags")
        if tags is not None and (
            not isinstance(tags, list) or not all(isinstance(t, str) for t in tags)
        ):
            errors.append(f"{prefix}: tags must be an array of strings or null")
        for field in ("artist_name", "source_url"):
            if row.get(field) is not None and not isinstance(row[field], str):
                errors.append(f"{prefix}: {field} must be a string or null")
        dominant = row.get("color_dominant")
        if dominant is not None and not rgb_valid(dominant):
            errors.append(
                f"{prefix}: color_dominant must contain three integers 0..255"
            )
        palette = row.get("color_palette")
        if palette is not None and (
            not isinstance(palette, list) or not all(rgb_valid(c) for c in palette)
        ):
            errors.append(f"{prefix}: invalid RGB palette")
    if errors:
        raise ValueError(
            f"Data quality failed ({len(errors)} violations): " + "; ".join(errors[:20])
        )
    return len(records)


@contextmanager
def warehouse(*, autocommit=False):
    connection = psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"],
        port=os.environ.get("WAREHOUSE_PORT", "5432"),
        dbname=os.environ["WAREHOUSE_DB"],
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        connect_timeout=10,
        options="-c timezone=UTC -c statement_timeout=60000",
    )
    try:
        if autocommit:
            connection.autocommit = True
            yield connection
        else:
            with connection:
                yield connection
    finally:
        connection.close()


def api_params(conf):
    offset, limit = conf.get("offset", 0), conf.get("limit", 100)
    if type(offset) is not int or offset < 0:
        raise ValueError("offset must be a nonnegative integer")
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("limit must be an integer in 1..100")
    return {"offset": offset, "limit": limit, "rating": "safe"}


def download(session):
    pages = []
    count = None
    ids = set()
    while count is None or len(ids) < count:
        offset = len(ids)
        response = session.get(
            "https://api.nekosapi.com/v4/images",
            params={"rating": "safe", "limit": 100, "offset": offset},
            timeout=(10, 30),
        )
        response.raise_for_status()
        page = response.json()
        if count is None:
            count = page["count"]
        if page["count"] != count or not page["items"]:
            raise ValueError(f"Catalog changed or empty page at offset {offset}")
        ids.update(item["id"] for item in page["items"])
        if len(ids) != offset + len(page["items"]) or len(ids) > count:
            raise ValueError(f"Duplicate IDs or inconsistent count at offset {offset}")
        pages.append(page)
        if len(pages) % 10 == 0 or len(ids) == count:
            LOGGER.info("Downloaded %s / %s", len(ids), count)
    return pages


def fetch_api(batch_id, request_params):
    observed_at = datetime.now(UTC).isoformat()
    with requests.Session() as session:
        session.headers.update(
            {"User-Agent": "etl-anime-hw2", "Accept": "application/json"}
        )
        session.mount(
            "https://",
            HTTPAdapter(
                max_retries=Retry(
                    total=3,
                    backoff_factor=1,
                    status_forcelist=[429, 500, 502, 503, 504],
                    allowed_methods=["GET"],
                    respect_retry_after_header=True,
                )
            ),
        )
        if not request_params:
            return {
                "batch_id": batch_id,
                "observed_at": observed_at,
                "source": "nekos_api_safe_full",
                "pages": download(session),
            }
        response = session.get(
            "https://api.nekosapi.com/v4/images",
            params=request_params,
            timeout=(10, 30),
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise TypeError("Unexpected API envelope; expected items array")
        if len(payload["items"]) > request_params["limit"]:
            raise ValueError("API ignored page limit")
        LOGGER.info(
            "Fetched offset=%s limit=%s records=%s",
            request_params["offset"],
            request_params["limit"],
            len(payload["items"]),
        )
    return {
        "batch_id": batch_id,
        "observed_at": observed_at,
        "source": "nekos_api_safe",
        "request_params": request_params,
        "pages": [payload],
    }


def register_batch(conf, run_id):
    source = conf.get("source", "api")
    request_params = {}
    if source == "sample":
        filename = conf.get("sample_file")
        if not isinstance(filename, str) or not filename:
            raise ValueError("sample_file is required for source=sample")
        root = (PROJECT / "sample_data").resolve()
        path = (root / filename).resolve()
        if not path.is_relative_to(root) or path.suffix != ".json":
            raise ValueError("sample_file must be a JSON file inside sample_data")
        envelope = json.loads(path.read_text())
        batch_id = checked_id(envelope["batch_id"])
        if conf.get("batch_id") and conf["batch_id"] != batch_id:
            raise ValueError("batch_id must match the saved input")
    elif source in ("api", "catalog"):
        if conf.get("sample_file"):
            raise ValueError("sample_file is only applicable to source=sample")
        if source == "api":
            request_params = api_params(conf)
        expected_source = (
            "nekos_api_safe_full" if source == "catalog" else "nekos_api_safe"
        )
        batch_id = checked_id(
            conf.get("batch_id")
            or "api_" + hashlib.sha256(run_id.encode()).hexdigest()[:24]
        )
        with warehouse() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT source, request_params FROM etl.batches WHERE batch_id=%s",
                (batch_id,),
            )
            existing = cursor.fetchone()
            if existing:
                if existing[0] != expected_source:
                    raise ValueError("batch_id is already used by another source")
                if existing[1] != request_params:
                    raise ValueError(
                        "batch_id already exists with different offset/limit"
                    )
                LOGGER.info("Reusing frozen API input batch_id=%s", batch_id)
                return batch_id
        envelope = fetch_api(batch_id, request_params)
    else:
        raise ValueError("source must be sample, api or catalog")
    pages = envelope["pages"]
    if (
        not isinstance(pages, list)
        or not pages
        or not all(
            isinstance(p, dict) and isinstance(p.get("items"), list) for p in pages
        )
    ):
        raise ValueError("Input requires nonempty pages with items arrays")
    observed_at = timestamp(envelope["observed_at"])
    digest = checksum(envelope)
    row_count = sum(len(p["items"]) for p in pages)
    with warehouse() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        cursor.execute(
            "SELECT input_sha256 FROM etl.batches WHERE batch_id=%s", (batch_id,)
        )
        existing = cursor.fetchone()
        if existing:
            if existing[0] != digest:
                raise ValueError(
                    "Immutable batch_id already exists with different input"
                )
            LOGGER.info("Reusing batch_id=%s sha256=%s", batch_id, digest)
            return batch_id
        cursor.execute(
            """INSERT INTO etl.batches
                (batch_id, observed_at, source, input_sha256, row_count, request_params)
                VALUES (%s, %s, %s, %s, %s, %s)""",
            (
                batch_id,
                observed_at,
                envelope["source"],
                digest,
                row_count,
                Json(request_params),
            ),
        )
        execute_values(
            cursor,
            "INSERT INTO raw.image_batches (batch_id, page_number, payload) VALUES %s",
            [(batch_id, i, Json(page)) for i, page in enumerate(pages)],
        )
    LOGGER.info("Frozen batch_id=%s rows=%s sha256=%s", batch_id, row_count, digest)
    return batch_id


def reject_batch(batch_id, error):
    with warehouse() as connection, connection.cursor() as cursor:
        cursor.execute(
            "UPDATE etl.batches SET status='rejected', error=%s WHERE batch_id=%s AND status IN ('raw','rejected','processing')",
            (str(error)[:2000], batch_id),
        )


def validate_raw(batch_id):
    with warehouse() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT payload FROM raw.image_batches WHERE batch_id=%s ORDER BY page_number",
            (batch_id,),
        )
        records = [item for (page,) in cursor.fetchall() for item in page["items"]]
    try:
        count = validate_records(records)
    except ValueError as exc:
        reject_batch(batch_id, exc)
        raise
    LOGGER.info("Raw quality passed: batch_id=%s records=%s", batch_id, count)


def activate_batch(batch_id):
    with (
        warehouse() as connection,
        connection.cursor(cursor_factory=RealDictCursor) as cursor,
    ):
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        cursor.execute(
            "SELECT * FROM etl.batches WHERE batch_id=%s FOR UPDATE", (batch_id,)
        )
        batch = cursor.fetchone()
        cursor.execute(
            "SELECT batch_id FROM etl.batches WHERE status='processing' AND batch_id<>%s",
            (batch_id,),
        )
        blocking = cursor.fetchone()
        if blocking:
            raise ValueError(
                f"Finish incomplete batch {blocking['batch_id']} before publishing another"
            )
        if batch["status"] == "completed":
            LOGGER.info("Already completed batch %s: publication is a no-op", batch_id)
            return False
        if batch["status"] == "rejected":
            raise ValueError(
                "Rejected inputs are immutable; supply a new corrected batch"
            )
        if batch["status"] != "processing":
            cursor.execute(
                "SELECT max(observed_at) AS watermark FROM etl.batches WHERE status='completed'"
            )
            watermark = cursor.fetchone()["watermark"]
            if watermark is not None and batch["observed_at"] <= watermark:
                raise ValueError(
                    "Late batch would roll back observed state; manual review required"
                )
            cursor.execute(
                "UPDATE etl.batches SET status='processing' WHERE batch_id=%s",
                (batch_id,),
            )
    return True


def run_dbt(batch_id, command, selection):
    checked_id(batch_id)
    args = [
        os.environ.get("DBT_BIN", "dbt"),
        command,
        "--project-dir",
        str(PROJECT / "dbt"),
        "--profiles-dir",
        str(PROJECT / "dbt"),
        "--vars",
        json.dumps({"batch_id": batch_id}),
        "--select",
        selection,
    ]
    # The ODS reconciliation also references the mart, built later in the DAG.
    if command == "test":
        args.extend(["--indirect-selection", "cautious"])
    LOGGER.info("dbt %s --select %s batch_id=%s", command, selection, batch_id)
    try:
        result = subprocess.run(
            args,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=300,
        )
        LOGGER.info("dbt output:\n%s", result.stdout)
        result.check_returncode()
    except subprocess.CalledProcessError as exc:
        if command == "test" and selection == "tag:staging":
            reject_batch(batch_id, exc)
        raise


def collect_metrics():
    with warehouse() as connection, connection.cursor() as cursor:
        metrics = {}
        for table, prefix, key in (
            ("ods.images", "ods", "image_id"),
            ("ods.image_history", "history", "version_id"),
        ):
            cursor.execute(f"""SELECT count(*), count(DISTINCT {key}),
                md5(coalesce(string_agg(to_jsonb(t)::text, '' ORDER BY {key}), ''))
                FROM {table} t""")
            count, unique, digest = cursor.fetchone()
            metrics.update(
                {
                    prefix + "_rows": count,
                    prefix + "_unique": unique,
                    prefix + "_checksum": digest,
                }
            )
        cursor.execute("SELECT count(*) FROM ods.image_history WHERE is_current")
        metrics["current_versions"] = cursor.fetchone()[0]
        cursor.execute("SELECT count(*) FROM raw.image_batches")
        metrics["raw_pages"] = cursor.fetchone()[0]
    return metrics


def finish_batch(batch_id, run_id):
    metrics = collect_metrics()
    with warehouse() as connection, connection.cursor() as cursor:
        cursor.execute(
            """UPDATE etl.batches SET status='completed', completed_at=CURRENT_TIMESTAMP,
                error=NULL, metrics=%s WHERE batch_id=%s AND status='processing'""",
            (Json(metrics), batch_id),
        )
        cursor.execute(
            """INSERT INTO etl.batch_attempts (run_id, batch_id, metrics) VALUES (%s,%s,%s)
                ON CONFLICT (run_id) DO UPDATE SET metrics=EXCLUDED.metrics,
                finished_at=CURRENT_TIMESTAMP""",
            (run_id, batch_id, Json(metrics)),
        )
    LOGGER.info("RESULT batch_id=%s %s", batch_id, json.dumps(metrics, sort_keys=True))
    return metrics
