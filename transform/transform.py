"""Landing CDC → canonical.customer.changed + Redis projector."""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import redis
from confluent_kafka import Consumer, KafkaException, Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("transform")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
LANDING_TOPIC = os.environ.get("LANDING_TOPIC", "landing.crm.customers")
CANONICAL_TOPIC = os.environ.get("CANONICAL_TOPIC", "canonical.customer.changed")
GROUP_ID = os.environ.get("GROUP_ID", "poc-v1-to-canonical")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))

_running = True


def _stop(*_args: object) -> None:
    global _running
    _running = False


def unwrap(msg: dict[str, Any]) -> dict[str, Any]:
    """Accept plain Debezium JSON or Connect schema-wrapped payload."""
    if "payload" in msg and isinstance(msg["payload"], dict):
        return msg["payload"]
    return msg


def row_to_customer(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if not row:
        return None
    return {
        "source_customer_id": str(row.get("id")),
        "email": row.get("email"),
        "first_name": row.get("first_name"),
        "last_name": row.get("last_name"),
        "updated_at": row.get("updated_at"),
    }


def to_canonical(payload: dict[str, Any]) -> dict[str, Any]:
    op = payload.get("op", "u")
    after = payload.get("after")
    before = payload.get("before")
    customer = row_to_customer(after) or row_to_customer(before)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "example.customer.changed.v1",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "source_system": "crm.postgres",
        "op": op,
        "customer": None if op == "d" else customer,
        # keep id on delete for Redis keying
        "_delete_id": (row_to_customer(before) or {}).get("source_customer_id")
        if op == "d"
        else None,
    }


def apply_redis(r: redis.Redis, event: dict[str, Any]) -> None:
    op = event["op"]
    if op == "d":
        cid = event.get("_delete_id")
        if cid:
            r.delete(f"customer:{cid}")
            log.info("redis DEL customer:%s", cid)
        return

    customer = event.get("customer") or {}
    cid = customer.get("source_customer_id")
    if not cid:
        return
    doc = {k: v for k, v in event.items() if not k.startswith("_")}
    r.set(f"customer:{cid}", json.dumps(doc))
    log.info("redis SET customer:%s op=%s", cid, op)


def main() -> int:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    for attempt in range(30):
        try:
            r.ping()
            break
        except redis.RedisError:
            log.warning("waiting for redis (%s/30)", attempt + 1)
            time.sleep(2)
    else:
        log.error("redis not reachable")
        return 1

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    consumer.subscribe([LANDING_TOPIC])
    log.info(
        "listening on %s → %s + redis",
        LANDING_TOPIC,
        CANONICAL_TOPIC,
    )

    while _running:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("consumer error: %s", msg.error())
            continue
        try:
            raw = json.loads(msg.value().decode("utf-8"))
            payload = unwrap(raw)
            event = to_canonical(payload)
            key = (
                (event.get("customer") or {}).get("source_customer_id")
                or event.get("_delete_id")
                or event["event_id"]
            )
            out = {k: v for k, v in event.items() if not k.startswith("_")}
            producer.produce(
                CANONICAL_TOPIC,
                key=str(key).encode("utf-8"),
                value=json.dumps(out).encode("utf-8"),
            )
            producer.poll(0)
            apply_redis(r, event)
            log.info("canonical op=%s key=%s", event["op"], key)
        except (json.JSONDecodeError, KafkaException, redis.RedisError) as exc:
            log.exception("failed to process message: %s", exc)

    producer.flush()
    consumer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
