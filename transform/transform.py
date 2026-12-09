"""Landing CDC → canonical CloudEvents+Avro + Redis projector."""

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
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("transform")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SCHEMA_REGISTRY_URL = os.environ.get(
    "SCHEMA_REGISTRY_URL", "http://schema-registry:8081"
)
LANDING_TOPIC = os.environ.get("LANDING_TOPIC", "landing.crm.customers")
CANONICAL_TOPIC = os.environ.get("CANONICAL_TOPIC", "canonical.customer.changed")
GROUP_ID = os.environ.get("GROUP_ID", "poc-v1-to-canonical")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
CE_SOURCE = os.environ.get("CE_SOURCE", "urn:example:crm:postgres")
CE_TYPE = os.environ.get("CE_TYPE", "example.customer.changed.v1")
CE_DATACLASSIFICATION = os.environ.get(
    "CE_DATACLASSIFICATION", "confidential"
)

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


def build_event(payload: dict[str, Any]) -> dict[str, Any]:
    """Map Debezium envelope → CloudEvents context + Avro payload dict."""
    op = payload.get("op", "u")
    after = payload.get("after")
    before = payload.get("before")
    customer = row_to_customer(after) or row_to_customer(before)
    delete_id = (
        (row_to_customer(before) or {}).get("source_customer_id")
        if op == "d"
        else None
    )
    subject_id = (
        (customer or {}).get("source_customer_id")
        or delete_id
        or "unknown"
    )
    source_meta = payload.get("source") or {}
    correlation = (
        f"tx:{source_meta['txId']}"
        if source_meta.get("txId") is not None
        else str(uuid.uuid4())
    )
    ce_id = str(uuid.uuid4())
    event_time = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    return {
        "ce": {
            "specversion": "1.0",
            "id": ce_id,
            "source": CE_SOURCE,
            "type": CE_TYPE,
            "time": event_time,
            "subject": f"customer/{subject_id}",
            "datacontenttype": "application/avro",
            "correlationid": correlation,
            "dataclassification": CE_DATACLASSIFICATION,
        },
        "avro": {
            "op": op,
            "customer": None if op == "d" else customer,
        },
        "_delete_id": delete_id,
        "_key": subject_id if subject_id != "unknown" else ce_id,
    }


def ce_headers(ce: dict[str, str], dataschema: str) -> list[tuple[str, bytes]]:
    """CloudEvents 1.0 binary mode → Kafka headers (ce_ prefix)."""
    attrs = {
        "ce_specversion": ce["specversion"],
        "ce_id": ce["id"],
        "ce_source": ce["source"],
        "ce_type": ce["type"],
        "ce_time": ce["time"],
        "ce_subject": ce["subject"],
        "ce_datacontenttype": ce["datacontenttype"],
        "ce_dataschema": dataschema,
        "ce_correlationid": ce["correlationid"],
        "ce_dataclassification": ce["dataclassification"],
    }
    return [(k, v.encode("utf-8")) for k, v in attrs.items()]


def apply_redis(
    r: redis.Redis, event: dict[str, Any], dataschema: str
) -> None:
    op = event["avro"]["op"]
    ce = event["ce"]
    if op == "d":
        cid = event.get("_delete_id")
        if cid:
            r.delete(f"customer:{cid}")
            log.info("redis DEL customer:%s", cid)
        return

    customer = event["avro"].get("customer") or {}
    cid = customer.get("source_customer_id")
    if not cid:
        return
    doc = {
        "ce_id": ce["id"],
        "ce_type": ce["type"],
        "ce_time": ce["time"],
        "ce_subject": ce["subject"],
        "ce_source": ce["source"],
        "ce_correlationid": ce["correlationid"],
        "ce_dataclassification": ce["dataclassification"],
        "ce_dataschema": dataschema,
        "op": op,
        "customer": customer,
    }
    r.set(f"customer:{cid}", json.dumps(doc))
    log.info("redis SET customer:%s op=%s", cid, op)


def wait_for_schema_registry(url: str, attempts: int = 60) -> SchemaRegistryClient:
    client = SchemaRegistryClient({"url": url})
    for i in range(attempts):
        try:
            client.get_subjects()
            log.info("schema registry ready at %s", url)
            return client
        except Exception:
            log.warning("waiting for schema registry (%s/%s)", i + 1, attempts)
            time.sleep(2)
    raise RuntimeError(f"schema registry not reachable: {url}")


def wait_for_subject_schema(
    client: SchemaRegistryClient, subject: str, attempts: int = 60
) -> str:
    """Fetch writer schema from SR (must already be registered by schema-init)."""
    for i in range(attempts):
        try:
            meta = client.get_latest_version(subject)
            schema_str = meta.schema.schema_str
            log.info(
                "schema subject ready: %s id=%s version=%s",
                subject,
                meta.schema_id,
                meta.version,
            )
            return schema_str
        except Exception:
            log.warning(
                "waiting for subject %s (%s/%s)", subject, i + 1, attempts
            )
            time.sleep(2)
    raise RuntimeError(
        f"schema subject not registered: {subject} "
        "(run schema-init / scripts/register-schema.sh)"
    )


def main() -> int:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    subject = f"{CANONICAL_TOPIC}-value"
    sr_client = wait_for_schema_registry(SCHEMA_REGISTRY_URL)
    schema_str = wait_for_subject_schema(sr_client, subject)
    # Production-like: schema comes from SR; do not auto-register.
    avro_serializer = AvroSerializer(
        sr_client,
        schema_str,
        lambda obj, _ctx: obj,
        conf={
            "auto.register.schemas": False,
            "use.latest.version": True,
        },
    )
    # TopicNameStrategy subject; used for ce_dataschema
    dataschema_url = (
        f"{SCHEMA_REGISTRY_URL.rstrip('/')}"
        f"/subjects/{CANONICAL_TOPIC}-value/versions/latest"
    )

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
        "listening on %s → %s (CloudEvents+Avro) + redis",
        LANDING_TOPIC,
        CANONICAL_TOPIC,
    )

    ser_ctx = SerializationContext(CANONICAL_TOPIC, MessageField.VALUE)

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
            event = build_event(payload)
            key = str(event["_key"])
            value = avro_serializer(event["avro"], ser_ctx)
            headers = ce_headers(event["ce"], dataschema_url)
            producer.produce(
                CANONICAL_TOPIC,
                key=key.encode("utf-8"),
                value=value,
                headers=headers,
            )
            producer.poll(0)
            apply_redis(r, event, dataschema_url)
            log.info(
                "canonical op=%s key=%s ce_id=%s",
                event["avro"]["op"],
                key,
                event["ce"]["id"],
            )
        except (json.JSONDecodeError, KafkaException, redis.RedisError) as exc:
            log.exception("failed to process message: %s", exc)
        except Exception as exc:
            log.exception("failed to process message: %s", exc)

    producer.flush()
    consumer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
