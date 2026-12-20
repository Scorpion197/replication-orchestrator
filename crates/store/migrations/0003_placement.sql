-- Milestone 4: replication-aware placement. Resource declarations, binding
-- origin, queue order, budgets and the two kinds of reservation.

ALTER TABLE pipelines
    -- Declared once; legacy pipelines start undeclared and cannot be admitted
    -- until an operator declares them.
    ADD COLUMN source_cluster_id TEXT,
    ADD COLUMN slot_demand       INTEGER CHECK (slot_demand > 0),
    ADD COLUMN slot_demand_basis TEXT,
    ADD COLUMN assignment_origin TEXT CHECK (assignment_origin IN ('manual', 'automatic')),
    -- Decision metadata of an automatic placement.
    ADD COLUMN placement         JSONB,
    -- FIFO order among running intents; reset only by a new running intent.
    ADD COLUMN queue_seq         BIGINT,
    ADD COLUMN queued_at         TIMESTAMPTZ,
    ADD CONSTRAINT pipelines_resources_complete CHECK (
        (source_cluster_id IS NULL) = (slot_demand IS NULL)
        AND (source_cluster_id IS NULL) = (slot_demand_basis IS NULL)
    );

-- M3 bindings were made by an operator.
UPDATE pipelines SET assignment_origin = 'manual' WHERE worker_id IS NOT NULL;
ALTER TABLE pipelines ADD CONSTRAINT pipelines_origin_complete
    CHECK ((worker_id IS NULL) = (assignment_origin IS NULL));

CREATE SEQUENCE pipeline_queue_seq;
WITH ordered AS (
    SELECT id, updated_at, row_number() OVER (ORDER BY updated_at, id) AS n
    FROM pipelines WHERE desired_state = 'running'
)
UPDATE pipelines p SET queue_seq = o.n, queued_at = o.updated_at FROM ordered o WHERE p.id = o.id;
SELECT setval('pipeline_queue_seq', GREATEST((SELECT max(queue_seq) FROM pipelines), 1));

-- Configured budgets, synchronized from the controller configuration at
-- startup. Allocation transactions lock these rows: source first, then worker.
CREATE TABLE source_budgets (
    cluster_id          TEXT PRIMARY KEY,
    managed_slot_budget INTEGER NOT NULL CHECK (managed_slot_budget >= 0),
    revision            TEXT NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE worker_budgets (
    worker_id       TEXT PRIMARY KEY,
    execution_limit INTEGER NOT NULL CHECK (execution_limit >= 0),
    revision        TEXT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One per binding, for the binding's whole life. Never released in M4.
CREATE TABLE source_reservations (
    pipeline_id       TEXT PRIMARY KEY REFERENCES pipelines (id),
    source_cluster_id TEXT NOT NULL,
    slot_demand       INTEGER NOT NULL CHECK (slot_demand > 0),
    reserved_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX source_reservations_cluster ON source_reservations (source_cluster_id);

-- Zero or one per binding: an admitted (possibly in-flight) execution.
CREATE TABLE execution_reservations (
    pipeline_id TEXT PRIMARY KEY REFERENCES pipelines (id),
    worker_id   TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    generation  BIGINT NOT NULL CHECK (generation >= 1),
    origin      TEXT NOT NULL CHECK (origin IN ('placement', 'admission', 'migrated')),
    reserved_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX execution_reservations_worker ON execution_reservations (worker_id);

-- Conservative reconstruction: every bound pipeline that wants to run, or to
-- which a command may have been sent, holds one unit until a fresh, ordered
-- observation proves it free. Nothing is stopped to simplify the migration.
INSERT INTO execution_reservations (pipeline_id, worker_id, incarnation, generation, origin)
SELECT p.id, p.worker_id, COALESCE(w.authorized_incarnation, d.incarnation), p.generation, 'migrated'
FROM pipelines p
LEFT JOIN dispatches d ON d.pipeline_id = p.id
LEFT JOIN workers w ON w.id = p.worker_id
WHERE p.worker_id IS NOT NULL
  AND (p.desired_state = 'running' OR d.pipeline_id IS NOT NULL)
  AND COALESCE(w.authorized_incarnation, d.incarnation) IS NOT NULL;

CREATE OR REPLACE FUNCTION pipelines_guard_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.id, NEW.etl_pipeline_id, NEW.publication, NEW.source_profile, NEW.source_scope,
        NEW.state_profile, NEW.state_scope, NEW.destination_profile, NEW.destination_scope,
        NEW.destination_namespace, NEW.options, NEW.created_at)
       IS DISTINCT FROM
       (OLD.id, OLD.etl_pipeline_id, OLD.publication, OLD.source_profile, OLD.source_scope,
        OLD.state_profile, OLD.state_scope, OLD.destination_profile, OLD.destination_scope,
        OLD.destination_namespace, OLD.options, OLD.created_at) THEN
        RAISE EXCEPTION 'pipeline definitions are immutable' USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.generation < OLD.generation THEN
        RAISE EXCEPTION 'pipeline generation cannot regress' USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.worker_id IS NOT NULL
       AND (NEW.worker_id, NEW.assignment_id, NEW.assigned_at, NEW.assignment_origin, NEW.placement)
           IS DISTINCT FROM
           (OLD.worker_id, OLD.assignment_id, OLD.assigned_at, OLD.assignment_origin, OLD.placement) THEN
        RAISE EXCEPTION 'pipeline assignments are immutable' USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.source_cluster_id IS NOT NULL
       AND (NEW.source_cluster_id, NEW.slot_demand, NEW.slot_demand_basis)
           IS DISTINCT FROM (OLD.source_cluster_id, OLD.slot_demand, OLD.slot_demand_basis) THEN
        RAISE EXCEPTION 'resource declarations are immutable' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
