"""Apache Beam (DirectRunner): landing CDC → CloudEvents+Avro + Redis.

Kafka is polled from a Beam ``ParDo`` (DirectRunner-friendly). On Dataflow you
would typically switch the edges to Beam KafkaIO; the mapping DoFn stays the same.
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable

import apache_beam as beam
import redis
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("beam-transform")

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
CE_DATACLASSIFICATION = os.environ.get("CE_DATACLASSIFICATION", "confidential")
POLL_MAX_RECORDS = int(os.environ.get("POLL_MAX_RECORDS", "50"))
FIRE_INTERVAL_SEC = float(os.environ.get("FIRE_INTERVAL_SEC", "1.0"))


def wait_for_schema(url: str, subject: str, attempts: int = 60) -> str:
    client = SchemaRegistryClient({"url": url})
    for i in range(attempts):
        try:
            meta = client.get_latest_version(subject)
            log.info(
                "schema ready subject=%s id=%s version=%s",
                subject,
                meta.schema_id,
                meta.version,
            )
            return meta.schema.schema_str
        except Exception as exc:
            log.warning("waiting for subject %s (%s/%s): %s", subject, i + 1, attempts, exc)
            time.sleep(2)
    raise RuntimeError(f"schema subject not registered: {subject}")


def unwrap(msg: dict[str, Any]) -> dict[str, Any]:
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


def build_canonical(payload: dict[str, Any]) -> dict[str, Any]:
    op = payload.get("op", "u")
    after = payload.get("after")
    before = payload.get("before")
    customer = row_to_customer(after) or row_to_customer(before)
    delete_id = (
        (row_to_customer(before) or {}).get("source_customer_id") if op == "d" else None
    )
    subject_id = (customer or {}).get("source_customer_id") or delete_id or "unknown"
    source_meta = payload.get("source") or {}
    correlation = (
        f"tx:{source_meta['txId']}"
        if source_meta.get("txId") is not None
        else f"beam:{uuid.uuid4()}"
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
        "avro": {"op": op, "customer": None if op == "d" else customer},
        "key": subject_id if subject_id != "unknown" else ce_id,
        "delete_id": delete_id,
    }


def apply_redis(r: redis.Redis, event: dict[str, Any], dataschema: str) -> None:
    op = event["avro"]["op"]
    ce = event["ce"]
    if op == "d":
        cid = event.get("delete_id")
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


class PollLanding(beam.DoFn):
    """Poll Kafka landing forever (DirectRunner-friendly stand-in for KafkaIO)."""

    def __init__(self, bootstrap: str, topic: str, group_id: str):
        self._bootstrap = bootstrap
        self._topic = topic
        self._group_id = group_id
        self._consumer = None

    def setup(self):
        self._consumer = Consumer(
            {
                "bootstrap.servers": self._bootstrap,
                "group.id": self._group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )
        self._consumer.subscribe([self._topic])
        log.info("Beam poller subscribed to %s group=%s", self._topic, self._group_id)

    def teardown(self):
        if self._consumer is not None:
            self._consumer.close()

    def process(self, _) -> Iterable[bytes]:
        assert self._consumer is not None
        # Unbounded: keep the DirectRunner worker alive and emit landing records.
        while True:
            emitted = 0
            for _ in range(POLL_MAX_RECORDS):
                msg = self._consumer.poll(0.2)
                if msg is None:
                    break
                if msg.error():
                    log.error("consumer error: %s", msg.error())
                    continue
                emitted += 1
                yield msg.value()
            if emitted == 0:
                time.sleep(FIRE_INTERVAL_SEC)


class ToCanonicalAndWrite(beam.DoFn):
    """Map Debezium JSON → CE headers + Avro + Redis projection."""

    def __init__(
        self,
        bootstrap: str,
        schema_registry_url: str,
        canonical_topic: str,
        schema_str: str,
        dataschema_url: str,
        redis_host: str,
        redis_port: int,
    ):
        self._bootstrap = bootstrap
        self._schema_registry_url = schema_registry_url
        self._canonical_topic = canonical_topic
        self._schema_str = schema_str
        self._dataschema_url = dataschema_url
        self._redis_host = redis_host
        self._redis_port = redis_port
        self._producer = None
        self._serializer = None
        self._ser_ctx = None
        self._redis = None

    def setup(self):
        sr = SchemaRegistryClient({"url": self._schema_registry_url})
        self._serializer = AvroSerializer(
            sr,
            self._schema_str,
            lambda obj, _ctx: obj,
            conf={"auto.register.schemas": False, "use.latest.version": True},
        )
        self._ser_ctx = SerializationContext(self._canonical_topic, MessageField.VALUE)
        self._producer = Producer({"bootstrap.servers": self._bootstrap})
        self._redis = redis.Redis(
            host=self._redis_host, port=self._redis_port, decode_responses=True
        )
        for attempt in range(30):
            try:
                self._redis.ping()
                break
            except redis.RedisError:
                log.warning("waiting for redis (%s/30)", attempt + 1)
                time.sleep(2)
        else:
            raise RuntimeError("redis not reachable")

    def teardown(self):
        if self._producer is not None:
            self._producer.flush()
        if self._redis is not None:
            self._redis.close()

    def process(self, raw: bytes):
        assert (
            self._producer is not None
            and self._serializer is not None
            and self._redis is not None
        )
        try:
            payload = unwrap(json.loads(raw.decode("utf-8")))
            event = build_canonical(payload)
            value = self._serializer(event["avro"], self._ser_ctx)
            ce = event["ce"]
            headers = [
                ("ce_specversion", ce["specversion"].encode()),
                ("ce_id", ce["id"].encode()),
                ("ce_source", ce["source"].encode()),
                ("ce_type", ce["type"].encode()),
                ("ce_time", ce["time"].encode()),
                ("ce_subject", ce["subject"].encode()),
                ("ce_datacontenttype", ce["datacontenttype"].encode()),
                ("ce_dataschema", self._dataschema_url.encode()),
                ("ce_correlationid", ce["correlationid"].encode()),
                ("ce_dataclassification", ce["dataclassification"].encode()),
            ]
            self._producer.produce(
                self._canonical_topic,
                key=str(event["key"]).encode(),
                value=value,
                headers=headers,
            )
            self._producer.poll(0)
            apply_redis(self._redis, event, self._dataschema_url)
            log.info(
                "canonical op=%s key=%s ce_id=%s",
                event["avro"]["op"],
                event["key"],
                ce["id"],
            )
        except (json.JSONDecodeError, KafkaException, redis.RedisError) as exc:
            log.exception("failed to process landing record: %s", exc)
        except Exception as exc:
            log.exception("failed to process landing record: %s", exc)


def run() -> None:
    subject = f"{CANONICAL_TOPIC}-value"
    schema_str = wait_for_schema(SCHEMA_REGISTRY_URL, subject)
    dataschema_url = (
        f"{SCHEMA_REGISTRY_URL.rstrip('/')}/subjects/{subject}/versions/latest"
    )

    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    log.info(
        "Beam DirectRunner: %s → %s + redis (group=%s)",
        LANDING_TOPIC,
        CANONICAL_TOPIC,
        GROUP_ID,
    )

    with beam.Pipeline(options=options) as pipeline:
        (
            pipeline
            | "Start" >> beam.Create([None])
            | "PollLanding"
            >> beam.ParDo(PollLanding(KAFKA_BOOTSTRAP, LANDING_TOPIC, GROUP_ID))
            | "ToCanonicalWrite"
            >> beam.ParDo(
                ToCanonicalAndWrite(
                    KAFKA_BOOTSTRAP,
                    SCHEMA_REGISTRY_URL,
                    CANONICAL_TOPIC,
                    schema_str,
                    dataschema_url,
                    REDIS_HOST,
                    REDIS_PORT,
                )
            )
        )


if __name__ == "__main__":
    run()
