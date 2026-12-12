-- Runs once, on first initialisation of the orchestration volume.
-- ro-controller applies its own versioned migrations; the role owns the database.
CREATE ROLE orchestrator WITH LOGIN PASSWORD 'orchestrator-dev-password';
CREATE DATABASE orchestration OWNER orchestrator;
