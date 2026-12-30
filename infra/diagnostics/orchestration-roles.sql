-- Read-only role for the diagnostic collector (M7). Idempotent; run as a
-- superuser in the orchestration database. Development password only.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ro_collector') THEN
        CREATE ROLE ro_collector WITH LOGIN PASSWORD 'collector-dev-password';
    END IF;
END
$$;
ALTER ROLE ro_collector SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE orchestration TO ro_collector;
GRANT USAGE ON SCHEMA public TO ro_collector;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ro_collector;
-- Tables added by later migrations (owned by the orchestrator role).
ALTER DEFAULT PRIVILEGES FOR ROLE orchestrator IN SCHEMA public GRANT SELECT ON TABLES TO ro_collector;
