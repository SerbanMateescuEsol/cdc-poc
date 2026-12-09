#!/usr/bin/env python3
"""Register Avro schema with Schema Registry (CI-style; not done by beam-transform)."""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

SCHEMA_REGISTRY_URL = os.environ.get(
    "SCHEMA_REGISTRY_URL", "http://localhost:8081"
).rstrip("/")
SCHEMA_FILE = os.environ.get(
    "SCHEMA_FILE",
    os.path.join(os.path.dirname(__file__), "..", "schemas", "CustomerChanged.avsc"),
)
SCHEMA_SUBJECT = os.environ.get(
    "SCHEMA_SUBJECT", "canonical.customer.changed-value"
)
COMPATIBILITY = os.environ.get("SCHEMA_COMPATIBILITY", "BACKWARD")


def http_json(
    method: str, url: str, body: dict | None = None, timeout: float = 10.0
) -> tuple[int, object]:
    data = None
    headers = {"Accept": "application/vnd.schemaregistry.v1+json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/vnd.schemaregistry.v1+json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"message": raw}
        return exc.code, payload


def wait_ready(attempts: int = 60) -> None:
    url = f"{SCHEMA_REGISTRY_URL}/subjects"
    for i in range(1, attempts + 1):
        try:
            status, _ = http_json("GET", url)
            if status == 200:
                print(f"Schema Registry ready at {SCHEMA_REGISTRY_URL}")
                return
        except Exception as exc:
            print(f"waiting for Schema Registry ({i}/{attempts}): {exc}")
        time.sleep(2)
    raise SystemExit(f"Schema Registry not ready: {SCHEMA_REGISTRY_URL}")


def main() -> int:
    wait_ready()
    schema_path = os.path.abspath(SCHEMA_FILE)
    with open(schema_path, encoding="utf-8") as f:
        schema_str = f.read().strip()

    # Subject compatibility (idempotent)
    cfg_url = f"{SCHEMA_REGISTRY_URL}/config/{SCHEMA_SUBJECT}"
    status, payload = http_json(
        "PUT", cfg_url, {"compatibility": COMPATIBILITY}
    )
    if status not in (200, 204):
        # Subject may not exist yet; global BACKWARD in Compose still applies.
        print(f"note: could not set subject compatibility ({status}): {payload}")

    reg_url = f"{SCHEMA_REGISTRY_URL}/subjects/{SCHEMA_SUBJECT}/versions"
    status, payload = http_json("POST", reg_url, {"schema": schema_str})
    if status not in (200, 201):
        print(f"schema registration failed ({status}): {payload}", file=sys.stderr)
        return 1

    print(
        f"registered {SCHEMA_SUBJECT} "
        f"id={payload.get('id')} version={payload.get('version')} "
        f"from {schema_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
