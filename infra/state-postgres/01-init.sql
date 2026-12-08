-- Runs once, on first initialisation of the state volume.
-- ETL creates its own `etl` schema and tables here through its store
-- migrations (run by PostgresStore::new), so the role owns the database.
CREATE ROLE etl_state WITH LOGIN PASSWORD 'etl-state-dev-password';
CREATE DATABASE etl_state OWNER etl_state;
