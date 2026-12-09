# PoC v1 — context

Local proof of Customer CDC with a canonical hop: Postgres → Kafka Connect (Debezium) → Beam transform → CloudEvents + Avro on Kafka → Redis (serving-style sink for now).

## Decisions

| Decision | Choice |
|---|---|
| Runtime | Local Docker Compose |
| CDC | **Kafka Connect + Debezium Postgres** source connector (JsonConverter) |
| Canonical | **CloudEvents 1.0** (binary mode headers) + **Avro** payload |
| Schema registry | **Confluent Schema Registry** (compatibility **BACKWARD**) |
| Scope | Customer CDC → canonical `CustomerChanged` → Redis |
| Sink | **Redis** for now (JSON projection). Warehouse sink deferred |
| Transform | Python Apache Beam **DirectRunner**: landing → canonical + Redis |
| Platform | Local only in v1 (no managed cloud services) |

## Architecture

```mermaid
flowchart LR
  PG["Postgres CRM sample"]
  KC["Kafka Connect + Debezium"]
  KRaw["Kafka landing.crm.customers"]
  BEAM["Beam transform"]
  SR["Schema Registry"]
  KCan["Kafka canonical.customer.changed"]
  REDIS["Redis customer:id"]

  PG --> KC --> KRaw --> BEAM
  BEAM --> SR
  BEAM --> KCan
  BEAM --> REDIS
```

| Piece | Choice | Role |
|---|---|---|
| Source | Official `postgres:16` + `wal_level=logical` (see `postgres/cdc.conf`) | Sample `crm.customers` |
| CDC | Kafka Connect worker + Debezium Postgres connector | WAL → landing topic (JSON) |
| Bus | Kafka (Debezium Compose stack) | Landing + canonical topics |
| Registry | Confluent Schema Registry | Avro schemas; subject `canonical.customer.changed-value` |
| Schema publish | Compose `schema-init` / `scripts/register-schema.py` | CI-style registration (not Beam) |
| Schema | [`schemas/CustomerChanged.avsc`](schemas/CustomerChanged.avsc) | Avro business payload (`op` + `customer`) |
| Transform | Python Beam DirectRunner (`beam-transform/`) | CE headers + Avro + Redis (Dataflow stand-in) |
| Sink | Redis via Beam (PoC shortcut) | `customer:{source_customer_id}` → JSON (not Avro) |
| Zones | Topic naming | `landing.*` then `canonical.*` |

## Where canonical mapping happens

**To canonical** happens **only** in `beam-transform`:

1. Debezium/Connect writes source-shaped CDC JSON to `landing.crm.customers`.
2. `schema-init` (or `register-schema.sh`) publishes `CustomerChanged.avsc` to Schema Registry.
3. Beam builds CloudEvents context + Avro payload using the **already registered** schema, publishes `canonical.customer.changed` (CE headers + Confluent Avro wire format).
4. Same process projects a JSON document to Redis (PoC shortcut; a future sink should consume the canonical topic instead).
5. Connect SMTs are limited to light plumbing if needed — not the shared canonical model.

## Canonical record shape

- **Kafka headers:** CloudEvents 1.0 (`specversion`, `id`, `source`, `type`, `time`, `subject`, `datacontenttype`, `dataschema`) plus extensions `correlationid`, `dataclassification`.
- **Kafka value:** Avro `CustomerChanged` (`op`, `customer`) with Confluent framing (`magic byte + schema id + bytes`).
- **`op`:** Debezium-style `c` / `u` / `d` / `r` carried in the Avro payload for sink/ELT branching.

## Non-goals (v1)

- Analytical warehouse / lakehouse landing
- Managed cloud data platform services
- Extra domain event flows beyond Customer CDC
- Decoupled Redis/warehouse consumers of the canonical topic (Beam still projects to Redis)

## Topic & Redis conventions

| Channel | Content |
|---|---|
| `landing.crm.customers` | Raw Debezium CDC (JSON) |
| `canonical.customer.changed` | CloudEvents headers + Avro value |
| Redis `customer:{id}` | Latest JSON projection (deleted on `op=d`) |

## Success criteria

1. Insert/update/delete on `crm.customers` appears on the landing topic.
2. Canonical topic carries Avro (not plain JSON); CE headers present on the record.
3. Schema appears in Schema Registry under `canonical.customer.changed-value`.
4. Redis key reflects the latest customer state (absent after delete).

## Future development

- **Apicurio Registry** as an alternative to Confluent Schema Registry (prefer Confluent-compatible API to limit client changes).
- Decouple sinks: consume `canonical.customer.changed` with Kafka Connect / a dedicated consumer (e.g. warehouse append / Redis projector); stop applying Redis inside Beam.
- Run the Beam pipeline on **Dataflow** (same job shape; change runner / Kafka connectivity).
