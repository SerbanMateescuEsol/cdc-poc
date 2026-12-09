CREATE SCHEMA IF NOT EXISTS crm;

CREATE TABLE crm.customers (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  email      TEXT NOT NULL UNIQUE,
  first_name TEXT,
  last_name  TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Debezium / logical replication
CREATE PUBLICATION poc_crm FOR TABLE crm.customers;

INSERT INTO crm.customers (email, first_name, last_name) VALUES
  ('ada@example.com', 'Ada', 'Lovelace'),
  ('alan@example.com', 'Alan', 'Turing');
