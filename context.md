# PoC v1 — context

Local proof of Customer CDC with a canonical hop: Postgres → Kafka Connect (Debezium) → Kafka → transform → Redis (serving-style sink for now).

## Decisions

| Decision | Choice |
|---|---|
| Runtime | Local Docker Compose |
| CDC | **Kafka Connect + Debezium Postgres** source connector (JsonConverter) |
| Scope | Customer CDC → canonical `CustomerChanged` → Redis |
| Sink | **Redis** for now (key/value cache of canonical customer). Warehouse sink deferred |
| Transform | Small Python service (landing → canonical topic + Redis write) |
| Platform | Local only in v1 (no managed cloud services) |

## Architecture

```mermaid
flowchart LR
  PG["Postgres CRM sample"]
  KC["Kafka Connect + Debezium"]
  KRaw["Kafka landing.crm.customers"]
  XF["Transform service"]
  KCan["Kafka canonical.customer.changed"]
  REDIS["Redis customer:id"]

  PG --> KC --> KRaw --> XF --> KCan
  XF --> REDIS
```

| Piece | Choice | Role |
|---|---|---|
| Source | Official `postgres:16` + `wal_level=logical` (see `postgres/cdc.conf`) | Sample `crm.customers` |
| CDC | Kafka Connect worker + Debezium Postgres connector | WAL → landing topic |
| Bus | Kafka (Debezium Compose stack) | Landing + canonical topics |
| Converters | JsonConverter | Bootstrap without schema registry |
| Transform | Python consumer/producer | Debezium envelope → canonical; project to Redis |
| Sink | Redis | `customer:{source_customer_id}` → JSON |
| Zones | Topic naming | `landing.*` then `canonical.*` |

## Where canonical mapping happens

**To canonical** happens **only** in the transform service:

1. Debezium/Connect writes source-shaped CDC to `landing.crm.customers`.
2. Transform maps to canonical `CustomerChanged`, publishes `canonical.customer.changed`, and upserts/deletes in Redis.
3. Connect SMTs are limited to light plumbing if needed — not the shared canonical model.

## Non-goals (v1)

- Analytical warehouse / lakehouse landing
- Managed cloud data platform services
- Extra domain event flows beyond Customer CDC
- Schema registry / full CloudEvents (follow-up)

## Topic & Redis conventions

| Channel | Content |
|---|---|
| `landing.crm.customers` | Raw Debezium CDC |
| `canonical.customer.changed` | Canonical JSON events |
| Redis `customer:{id}` | Latest canonical customer document (deleted on `op=d`) |

## Success criteria

1. Insert/update/delete on `crm.customers` appears on the landing topic.
2. Matching event on `canonical.customer.changed`.
3. Redis key reflects the latest customer state (absent after delete).

## Open follow-ups

- Replace Redis projector with a warehouse sink (e.g. BigQuery Connect sink)
- Schema registry + Avro + CloudEvents
- Stream processor (e.g. Apache Beam) instead of the Python transform
