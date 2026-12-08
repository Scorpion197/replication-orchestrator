-- Runs once, on first initialisation of the source volume.
-- Development-only credentials.

CREATE DATABASE source_db;

-- Dedicated replication role (no superuser). ETL source helpers are installed
-- separately by an admin (`ro-worker prepare-source`), as upstream documents
-- for non-superuser replication roles.
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator-dev-password';
GRANT CONNECT ON DATABASE source_db TO replicator;

\connect source_db

GRANT USAGE ON SCHEMA public TO replicator;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO replicator;

-- Three small, independent demonstration datasets. Each has a stable primary
-- key. Replica identity is FULL (set below): ClickHouse's ReplacingMergeTree
-- layout supports it, and it lets ETL fill unchanged TOASTed text values on
-- updates (upstream rejects such updates otherwise).
CREATE TABLE public.orders (
    id          bigint PRIMARY KEY,
    customer    text    NOT NULL,
    total_cents bigint  NOT NULL,
    status      text    NOT NULL
);
CREATE TABLE public.customers (
    id    bigint PRIMARY KEY,
    name  text NOT NULL,
    email text NOT NULL
);
CREATE TABLE public.events (
    id      bigint PRIMARY KEY,
    kind    text NOT NULL,
    payload text NOT NULL
);

INSERT INTO public.orders
SELECT g, 'customer-' || g, g * 100, 'new' FROM generate_series(1, 50) AS g;
INSERT INTO public.customers
SELECT g, 'name-' || g, 'user' || g || '@example.invalid' FROM generate_series(1, 30) AS g;
INSERT INTO public.events
SELECT g, 'kind-' || (g % 3), 'payload-' || g FROM generate_series(1, 40) AS g;

ALTER TABLE public.orders REPLICA IDENTITY FULL;
ALTER TABLE public.customers REPLICA IDENTITY FULL;
ALTER TABLE public.events REPLICA IDENTITY FULL;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO replicator;

-- Explicit, disjoint publications: never FOR ALL TABLES, so ETL's own `etl`
-- schema can never be replicated.
CREATE PUBLICATION orders_pub FOR TABLE public.orders;
CREATE PUBLICATION customers_pub FOR TABLE public.customers;
CREATE PUBLICATION events_pub FOR TABLE public.events;
