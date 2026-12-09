# PoC v1 — Customer CDC → canonical → Redis

Postgres changes are captured with **Kafka Connect + Debezium**, mapped to a canonical `CustomerChanged` event by a small Python service, published to Kafka, and projected into **Redis**.

Very loosely based on [Kafka Connect: Understanding Workers and Converters](https://medium.com/@erickzanetti/kafka-connect-understanding-workers-and-converters-538abced86c8) (Connect workers/converters + Docker idea; this PoC uses Postgres as CDC source, a canonical transform hop, and Redis instead of a JDBC sink).

See [context.md](context.md) for architecture decisions.

## Postgres (CDC source)

Uses the official **`postgres:16`** image (not Debezium’s Postgres image). Logical decoding is enabled explicitly — same idea as the tutorial’s MySQL `my.cnf`, but for Postgres WAL:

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

If you previously ran the Debezium Postgres image, recreate volumes so the new config applies:

```bash
docker compose down -v && docker compose up -d --build
```

## Quick start

```bash
cd PoC_v1
docker compose up -d --build
./scripts/register-connector.sh
```

Wait until `crm-customers-source` is `RUNNING`:

```bash
curl -s http://localhost:8083/connectors/crm-customers-source/status | jq
```

## Verify

**1. Seed change in Postgres**

```bash
docker compose exec postgres psql -U crm -d crm -c \
  "INSERT INTO crm.customers (email, first_name, last_name)
   VALUES ('grace@example.com', 'Grace', 'Hopper');"
```

**2. Landing topic (raw CDC)**

```bash
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic landing.crm.customers \
  --from-beginning --max-messages 1
```

**3. Canonical topic**

```bash
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic canonical.customer.changed \
  --from-beginning --max-messages 3
```

**4. Redis**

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
| postgres | 5432 | Official `postgres:16` with logical decoding (`cdc.conf` / compose `-c`) |
| kafka | 9092 | Event bus |
| connect | 8083 | Debezium Postgres source |
| redis | 6379 | Canonical customer cache |
| transform | — | Landing → canonical + Redis |

## Tear down

```bash
docker compose down -v
```
