"""Spark MERGE sink: canonical.customer.changed (CE+Avro) → Iceberg current-state customer.

Consumes Kafka with Confluent Avro (same wire format as Beam), then upserts into
``lake.crm.customer`` via Spark SQL MERGE (Iceberg v2).
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

ROW_SCHEMA = StructType(
    [
        StructField("source_customer_id", StringType(), False),
        StructField("email", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("ce_id", StringType(), True),
        StructField("ce_time", StringType(), True),
        StructField("op", StringType(), False),
    ]
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("spark-iceberg-sink")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SCHEMA_REGISTRY_URL = os.environ.get(
    "SCHEMA_REGISTRY_URL", "http://schema-registry:8081"
)
CANONICAL_TOPIC = os.environ.get("CANONICAL_TOPIC", "canonical.customer.changed")
GROUP_ID = os.environ.get("GROUP_ID", "poc-v1-iceberg-customer")
LAKEKEEPER_URI = os.environ.get("LAKEKEEPER_URI", "http://lakekeeper:8181/catalog")
WAREHOUSE = os.environ.get("ICEBERG_WAREHOUSE", "lake")
NAMESPACE = os.environ.get("ICEBERG_NAMESPACE", "crm")
TABLE = os.environ.get("ICEBERG_TABLE", "customer")
FQN = f"{WAREHOUSE}.{NAMESPACE}.{TABLE}"
BATCH_MAX = int(os.environ.get("BATCH_MAX", "50"))
POLL_TIMEOUT = float(os.environ.get("POLL_TIMEOUT", "1.0"))
IDLE_SLEEP = float(os.environ.get("IDLE_SLEEP", "1.0"))
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "minioadmin")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")


def build_spark() -> SparkSession:
    jars = os.environ.get(
        "SPARK_JARS",
        "/opt/jars/iceberg-spark-runtime.jar,/opt/jars/iceberg-aws-bundle.jar",
    )
    builder = (
        SparkSession.builder.appName("poc-v1-iceberg-customer")
        .master("local[2]")
        .config("spark.jars", jars)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{WAREHOUSE}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{WAREHOUSE}.type", "rest")
        .config(f"spark.sql.catalog.{WAREHOUSE}.uri", LAKEKEEPER_URI)
        .config(f"spark.sql.catalog.{WAREHOUSE}.warehouse", WAREHOUSE)
        .config(f"spark.sql.catalog.{WAREHOUSE}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{WAREHOUSE}.s3.endpoint", S3_ENDPOINT)
        .config(f"spark.sql.catalog.{WAREHOUSE}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{WAREHOUSE}.s3.access-key-id", S3_ACCESS_KEY)
        .config(f"spark.sql.catalog.{WAREHOUSE}.s3.secret-access-key", S3_SECRET_KEY)
        .config(f"spark.sql.catalog.{WAREHOUSE}.client.region", S3_REGION)
        .config("spark.sql.defaultCatalog", WAREHOUSE)
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        # MinIO via Hadoop S3A as fallback for some Iceberg paths
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )
    return builder.getOrCreate()


def ensure_table(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {WAREHOUSE}.{NAMESPACE}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {FQN} (
          source_customer_id STRING,
          email STRING,
          first_name STRING,
          last_name STRING,
          updated_at STRING,
          ce_id STRING,
          ce_time STRING,
          op STRING
        )
        USING iceberg
        TBLPROPERTIES (
          'format-version' = '2',
          'write.merge.mode' = 'merge-on-read'
        )
        """
    )
    log.info("Iceberg table ready: %s", FQN)


def header_map(msg) -> dict[str, str]:
    out: dict[str, str] = {}
    if not msg.headers():
        return out
    for key, val in msg.headers():
        if val is None:
            continue
        out[key] = val.decode("utf-8", errors="replace")
    return out


def record_from_message(msg, deserializer: AvroDeserializer, ctx: SerializationContext) -> dict[str, Any] | None:
    key = msg.key().decode("utf-8") if msg.key() else None
    headers = header_map(msg)
    payload = deserializer(msg.value(), ctx)
    if payload is None:
        return None
    op = payload.get("op") or "u"
    customer = payload.get("customer") or {}
    source_id = customer.get("source_customer_id") or key
    if not source_id:
        log.warning("skipping record without source_customer_id")
        return None
    return {
        "source_customer_id": str(source_id),
        "email": customer.get("email"),
        "first_name": customer.get("first_name"),
        "last_name": customer.get("last_name"),
        "updated_at": customer.get("updated_at"),
        "ce_id": headers.get("ce_id"),
        "ce_time": headers.get("ce_time"),
        "op": op,
    }


def merge_batch(spark: SparkSession, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    df = spark.createDataFrame(rows, schema=ROW_SCHEMA)
    df.createOrReplaceTempView("customer_batch")
    spark.sql(
        f"""
        MERGE INTO {FQN} t
        USING customer_batch s
        ON t.source_customer_id = s.source_customer_id
        WHEN MATCHED AND s.op = 'd' THEN DELETE
        WHEN MATCHED AND s.op <> 'd' THEN UPDATE SET
          t.email = s.email,
          t.first_name = s.first_name,
          t.last_name = s.last_name,
          t.updated_at = s.updated_at,
          t.ce_id = s.ce_id,
          t.ce_time = s.ce_time,
          t.op = s.op
        WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
          source_customer_id, email, first_name, last_name,
          updated_at, ce_id, ce_time, op
        ) VALUES (
          s.source_customer_id, s.email, s.first_name, s.last_name,
          s.updated_at, s.ce_id, s.ce_time, s.op
        )
        """
    )
    log.info("merged batch size=%s ops=%s", len(rows), {r["op"] for r in rows})


def wait_schema_registry(url: str, attempts: int = 60) -> SchemaRegistryClient:
    client = SchemaRegistryClient({"url": url})
    for i in range(attempts):
        try:
            client.get_subjects()
            log.info("schema registry ready at %s", url)
            return client
        except Exception as exc:
            log.warning("waiting for schema registry (%s/%s): %s", i + 1, attempts, exc)
            time.sleep(2)
    raise RuntimeError(f"schema registry not reachable: {url}")


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    ensure_table(spark)

    sr = wait_schema_registry(SCHEMA_REGISTRY_URL)
    deserializer = AvroDeserializer(sr)
    ser_ctx = SerializationContext(CANONICAL_TOPIC, MessageField.VALUE)

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([CANONICAL_TOPIC])
    log.info("consuming %s → MERGE %s", CANONICAL_TOPIC, FQN)

    try:
        while True:
            rows: list[dict[str, Any]] = []
            for _ in range(BATCH_MAX):
                msg = consumer.poll(POLL_TIMEOUT)
                if msg is None:
                    break
                if msg.error():
                    log.error("kafka error: %s", msg.error())
                    continue
                try:
                    row = record_from_message(msg, deserializer, ser_ctx)
                    if row:
                        rows.append(row)
                except Exception:
                    log.exception("failed to decode canonical record")
            if rows:
                try:
                    merge_batch(spark, rows)
                except Exception:
                    log.exception("MERGE failed; will retry after sleep")
                    time.sleep(3)
            else:
                time.sleep(IDLE_SLEEP)
    except KafkaException:
        log.exception("kafka failure")
        raise
    finally:
        consumer.close()
        spark.stop()


if __name__ == "__main__":
    main()
