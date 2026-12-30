-- Monitoring role for slot and WAL diagnostics (M7). Idempotent; run as a
-- superuser on each source cluster. It cannot replicate, write or drop slots.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ro_diag') THEN
        CREATE ROLE ro_diag WITH LOGIN PASSWORD 'diag-dev-password';
    END IF;
END
$$;
ALTER ROLE ro_diag SET default_transaction_read_only = on;
GRANT pg_monitor TO ro_diag;
GRANT EXECUTE ON FUNCTION pg_control_system() TO ro_diag;
