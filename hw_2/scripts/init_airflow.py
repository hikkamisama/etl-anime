import json
import os
import subprocess

from pipeline import PROJECT, warehouse

with warehouse() as connection, connection.cursor() as cursor:
    cursor.execute((PROJECT / "sql/001_init.sql").read_text())
subprocess.run(["airflow", "db", "migrate"], check=True)
result = subprocess.run(
    ["airflow", "users", "list", "--output", "json"],
    check=True,
    capture_output=True,
    text=True,
)
users = None
for position, char in enumerate(result.stdout):
    if char != "[":
        continue
    try:
        value, _ = json.JSONDecoder().raw_decode(result.stdout[position:])
    except ValueError:
        continue
    if isinstance(value, list) and all(
        isinstance(u, dict) and "username" in u for u in value
    ):
        users = value
        break
if users is None:
    raise RuntimeError("Cannot read the Airflow user list")
username = os.environ["AIRFLOW_ADMIN_USER"]
if not any(user["username"] == username for user in users):
    subprocess.run(
        [
            "airflow",
            "users",
            "create",
            "--username",
            username,
            "--password",
            os.environ["AIRFLOW_ADMIN_PASSWORD"],
            "--firstname",
            "Local",
            "--lastname",
            "Student",
            "--role",
            "Admin",
            "--email",
            "student@example.invalid",
        ],
        check=True,
    )
