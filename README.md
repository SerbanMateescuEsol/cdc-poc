# PoC v1 — Customer CDC → canonical (CloudEvents + Avro) → Redis

Postgres changes are captured with **Kafka Connect + Debezium**, mapped to a canonical **CloudEvents 1.0** envelope with an **Avro** payload (Confluent Schema Registry) by **Apache Beam** (Python, DirectRunner), published to Kafka, and projected into **Redis**.

See [context.md](context.md) for architecture decisions.

## Postgres (CDC source)

Uses the official **`postgres:16`** image (not Debezium’s Postgres image). Logical decoding is enabled explicitly — same idea as enabling a source DB change log in CDC demos:

| Setting | Where |
|---|---|
| `wal_level=logical` | `docker-compose.yml` `command: postgres -c …` |
| `max_replication_slots` / `max_wal_senders` | same |
| Human-readable copy | [`postgres/cdc.conf`](postgres/cdc.conf) (keep in sync with compose) |
| Schema, publication, seed data | [`postgres/init.sql`](postgres/init.sql) |

Check after start:

```bash
docker compose exec postgres psql -U crm -d crm -c "SHOW wal_level;"
# → logical
```

If you change Postgres image/config after a previous run, recreate volumes:

```bash
docker compose down -v && docker compose up -d --build
```

## Schema registry + Avro

| Piece | Detail |
|---|---|
| Registry | Confluent Schema Registry on port **8081** |
| Compatibility | `BACKWARD` (registry default in Compose) |
| Schema file | [`schemas/CustomerChanged.avsc`](schemas/CustomerChanged.avsc) |
| Subject | `canonical.customer.changed-value` (TopicNameStrategy) |
| Registration | **Separate** from Beam: Compose `schema-init` (or `./scripts/register-schema.sh`) |
| Beam transform | Loads writer schema from SR (`auto.register.schemas=false`); no `.avsc` in the image |
| Canonical Kafka value | Confluent Avro wire format (not JSON) |
| Canonical Kafka headers | CloudEvents 1.0 binary mode (`ce_*`) |

Schema registration (mirrors a CI “publish contract” step):

```bash
# automatic on compose up via schema-init, or manually:
./scripts/register-schema.sh
```

List subjects:

```bash
curl -s http://localhost:8081/subjects
curl -s http://localhost:8081/subjects/canonical.customer.changed-value/versions/latest | jq
```

**Future development:** swap Confluent Schema Registry for **Apicurio Registry** (ideally Confluent-compatible API) without changing the canonical Avro contract.

## Quick start

```bash
cd PoC_v1
docker compose up -d --build
./scripts/register-connector.sh
# schema-init already registered CustomerChanged; optional re-run:
# ./scripts/register-schema.sh
```

Wait until `crm-customers-source` is `RUNNING`:

```bash
curl -s http://localhost:8083/connectors/crm-customers-source/status | jq
```

## Verify

Automated (connector RUNNING, schema registered, stack up):

```bash
./scripts/verify-integration.sh
```

Manual steps below match what that script exercises.

**1. Seed change in Postgres**

```bash
docker compose exec postgres psql -U crm -d crm -c \
  "INSERT INTO crm.customers (email, first_name, last_name)
   VALUES ('grace@example.com', 'Grace', 'Hopper');"
```

**2. Landing topic (raw CDC JSON)**

```bash
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic landing.crm.customers \
  --from-beginning --max-messages 1
```

**3. Canonical topic (Avro — looks binary in a plain console consumer)**

Use the full name **`canonical.customer.changed`** (not `canonical.customer` — that typo auto-creates an empty topic and often shows `LEADER_NOT_AVAILABLE` briefly).

```bash
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic canonical.customer.changed \
  --property print.headers=true \
  --from-beginning --timeout-ms 10000
```

You should see `ce_specversion`, `ce_id`, `ce_type`, … headers; the value will not be readable JSON.

**4. Redis (JSON projection)**

```bash
docker compose exec redis redis-cli KEYS 'customer:*'
docker compose exec redis redis-cli GET customer:$(docker compose exec -T postgres \
  psql -U crm -d crm -Atc "SELECT id FROM crm.customers WHERE email='grace@example.com'")
```

**Update / delete**

```bash
docker compose exec postgres psql -U crm -d crm -c \
  "UPDATE crm.customers SET last_name='Hopper-Updated' WHERE email='grace@example.com';"

docker compose exec postgres psql -U crm -d crm -c \
  "DELETE FROM crm.customers WHERE email='grace@example.com';"
```

After delete, the Redis key should be gone.

## Services

| Service | Port | Role |
|---|---|---|
| postgres | 5432 | Official `postgres:16` with logical decoding |
| kafka | 9092 | Event bus |
| connect | 8083 | Debezium Postgres source |
| schema-registry | 8081 | Confluent Schema Registry (Avro) |
| schema-init | — | One-shot: register `CustomerChanged.avsc` then exit |
| redis | 6379 | Canonical customer cache (JSON) |
| beam-transform | — | Python Beam DirectRunner: landing → CE+Avro + Redis |

## Tear down

```bash
docker compose down -v
```
