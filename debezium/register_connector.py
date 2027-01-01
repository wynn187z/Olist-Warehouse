"""Đăng ký, kiểm tra trạng thái và xóa Debezium PostgreSQL connector một cách idempotent.

Đọc thông tin kết nối OLTP từ biến môi trường / file `.env` trong bộ nhớ
(không bao giờ in mật khẩu ra stdout/stderr hoặc ghi ngược vào file cấu hình).

Chạy:
    python debezium/register_connector.py --tables orders
    python debezium/register_connector.py --all
    python debezium/register_connector.py --status
    python debezium/register_connector.py --delete
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = ROOT_DIR / "debezium" / "register_connector.json"
VALID_TABLES: tuple[str, ...] = (
    "sim_clock",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "sellers",
    "products",
    "geolocation",
    "product_category_name_translation",
)


def _http_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    timeout: int = 15,
) -> tuple[int, dict[str, Any]]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8").strip()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace").strip()
        try:
            body = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            body = {"raw_error": raw}
        return exc.code, body


def _load_template() -> tuple[str, dict[str, str]]:
    doc = json.loads(DEFAULT_CONFIG_PATH.read_text(encoding="utf-8"))
    name = str(doc["name"])
    config = {k: str(v) for k, v in doc["config"].items()}
    return name, config


def _build_config(
    base_config: dict[str, str],
    tables: list[str],
    snapshot_mode: str | None = None,
) -> dict[str, str]:
    config = dict(base_config)
    config["database.user"] = os.getenv("OLTP_DB_USER", config["database.user"])
    config["database.dbname"] = os.getenv("OLTP_DB_NAME", config["database.dbname"])

    oltp_password = os.getenv("OLTP_DB_PASSWORD")
    if not oltp_password:
        raise ValueError("Missing OLTP_DB_PASSWORD in environment or .env file.")
    config["database.password"] = oltp_password

    config["table.include.list"] = ",".join(f"public.{t}" for t in tables)
    if snapshot_mode:
        config["snapshot.mode"] = snapshot_mode
    return config


def _wait_until_running(url: str, name: str, wait_seconds: int) -> int:
    deadline = time.monotonic() + max(wait_seconds, 1)
    status_url = f"{url}/connectors/{name}/status"
    last_body: dict[str, Any] = {}

    while time.monotonic() < deadline:
        code, body = _http_json("GET", status_url)
        if code == 200:
            last_body = body
            conn_state = body.get("connector", {}).get("state", "UNKNOWN")
            tasks = body.get("tasks", [])
            task_states = [t.get("state", "UNKNOWN") for t in tasks]

            if conn_state == "RUNNING" and tasks and all(s == "RUNNING" for s in task_states):
                print(f"Connector '{name}': RUNNING (tasks: {', '.join(task_states)})")
                return 0

            if conn_state == "FAILED" or any(s == "FAILED" for s in task_states):
                print(f"ERROR: Connector '{name}' failed: state={conn_state}, tasks={task_states}")
                for task in tasks:
                    if task.get("state") == "FAILED" and task.get("trace"):
                        print(f"Task {task.get('id')} trace:\n{task['trace']}")
                return 1
        time.sleep(1)

    print(f"TIMEOUT: Connector '{name}' did not reach RUNNING within {wait_seconds}s.")
    print(f"Last status: {json.dumps(last_body, indent=2)}")
    return 1


def _print_status(url: str, name: str) -> int:
    code, body = _http_json("GET", f"{url}/connectors/{name}/status")
    if code == 404:
        print(f"Connector '{name}' is not registered.")
        return 1
    if code != 200:
        print(f"ERROR ({code}): {json.dumps(body, indent=2)}")
        return 1
    print(json.dumps(body, indent=2))
    return 0


def _delete_connector(url: str, name: str) -> int:
    code, body = _http_json("DELETE", f"{url}/connectors/{name}")
    if code in (200, 204):
        print(f"Deleted connector '{name}'.")
        return 0
    if code == 404:
        print(f"Connector '{name}' does not exist (nothing to delete).")
        return 0
    print(f"ERROR ({code}): {json.dumps(body, indent=2)}")
    return 1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Register or manage the Olist Debezium PostgreSQL CDC connector."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Subset of public table names to capture (e.g. --tables orders).",
    )
    group.add_argument(
        "--all",
        action="store_true",
        help="Capture all 10 Olist tables (default when --tables is omitted).",
    )
    group.add_argument(
        "--status",
        action="store_true",
        help="Print current connector status and exit.",
    )
    group.add_argument(
        "--delete",
        action="store_true",
        help="Delete the connector if it exists and exit.",
    )
    parser.add_argument(
        "--snapshot-mode",
        choices=("no_data", "initial", "when_needed"),
        default=None,
        help="Override snapshot.mode from register_connector.json.",
    )
    parser.add_argument(
        "--url",
        default=None,
        help="Debezium Connect REST URL (defaults to DEBEZIUM_URL or http://localhost:8083).",
    )
    parser.add_argument(
        "--wait-seconds",
        type=int,
        default=20,
        help="Seconds to wait for connector and task to reach RUNNING (default: 20).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    load_dotenv(ROOT_DIR / ".env")
    base_url = (args.url or os.getenv("DEBEZIUM_URL") or "http://localhost:8083").rstrip("/")
    name, base_config = _load_template()

    if args.status:
        return _print_status(base_url, name)
    if args.delete:
        return _delete_connector(base_url, name)

    tables = list(args.tables) if args.tables else list(VALID_TABLES)
    invalid = [t for t in tables if t not in VALID_TABLES]
    if invalid:
        print(f"ERROR: Invalid table name(s): {', '.join(invalid)}", file=sys.stderr)
        print(f"Valid tables: {', '.join(VALID_TABLES)}", file=sys.stderr)
        return 1

    try:
        config = _build_config(base_config, tables, snapshot_mode=args.snapshot_mode)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    put_url = f"{base_url}/connectors/{name}/config"
    code, body = _http_json("PUT", put_url, payload=config)
    if code not in (200, 201):
        print(f"ERROR ({code}) registering connector '{name}':", file=sys.stderr)
        print(json.dumps(body, indent=2), file=sys.stderr)
        return 1

    action = "Created" if code == 201 else "Updated"
    print(f"{action} connector '{name}' at {base_url}")
    print(f"Snapshot mode : {config['snapshot.mode']}")
    print(f"Tables ({len(tables):>2})  : {', '.join(tables)}")
    return _wait_until_running(base_url, name, args.wait_seconds)


if __name__ == "__main__":
    raise SystemExit(main())
