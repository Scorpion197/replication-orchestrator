-- Milestone 5: assignment generations, handover workflows, target holds,
-- assignment history and worker maintenance.

ALTER TABLE pipelines
    -- Placement revision: 1 for the first binding, +1 per cutover.
    ADD COLUMN assignment_generation BIGINT,
    -- Handover that froze dispatch to the current assignment, if any.
    ADD COLUMN dispatch_frozen_by    TEXT;

-- Every existing binding is its pipeline's first assignment.
UPDATE pipelines SET assignment_generation = 1 WHERE worker_id IS NOT NULL;
ALTER TABLE pipelines
    ADD CONSTRAINT pipelines_assignment_generation_complete CHECK (
        (worker_id IS NULL) = (assignment_generation IS NULL)
        AND (assignment_generation IS NULL OR assignment_generation >= 1)
    ),
    DROP CONSTRAINT pipelines_assignment_origin_check,
    ADD CONSTRAINT pipelines_assignment_origin_check
        CHECK (assignment_origin IN ('manual', 'automatic', 'handover'));

ALTER TABLE execution_reservations
    DROP CONSTRAINT execution_reservations_origin_check,
    ADD CONSTRAINT execution_reservations_origin_check
        CHECK (origin IN ('placement', 'admission', 'migrated', 'handover'));

-- Controller-side maintenance (drain), distinct from a worker shutting down.
ALTER TABLE workers
    ADD COLUMN maintenance        BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN maintenance_since  TIMESTAMPTZ,
    ADD COLUMN maintenance_reason TEXT;

CREATE TABLE handovers (
    id                           TEXT PRIMARY KEY,
    pipeline_id                  TEXT NOT NULL REFERENCES pipelines (id),
    request_id                   TEXT NOT NULL UNIQUE,
    request                      JSONB NOT NULL,
    mode                         TEXT NOT NULL CHECK (mode IN ('planned', 'recovery')),
    phase                        TEXT NOT NULL CHECK (phase IN ('waiting_for_target',
                                     'target_reserved', 'retiring_origin', 'awaiting_evidence',
                                     'origin_safe', 'cutover_committed', 'completed', 'cancelled')),
    revision                     BIGINT NOT NULL DEFAULT 1,
    reason                       TEXT NOT NULL,
    origin_worker_id             TEXT NOT NULL,
    origin_assignment_id         TEXT NOT NULL,
    origin_assignment_generation BIGINT NOT NULL,
    origin_incarnation           TEXT NOT NULL,
    requested_target             TEXT,
    target_worker_id             TEXT,
    target_incarnation           TEXT,
    retire_command_id            TEXT,
    retire_dispatched_at         TIMESTAMPTZ,
    evidence                     JSONB,
    evidence_at                  TIMESTAMPTZ,
    new_assignment_id            TEXT,
    new_assignment_generation    BIGINT,
    blocker                      TEXT,
    blocker_message              TEXT,
    cutover_at                   TIMESTAMPTZ,
    finished_at                  TIMESTAMPTZ,
    created_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                   TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- At most one nonterminal handover per pipeline, whatever races.
CREATE UNIQUE INDEX handovers_one_active ON handovers (pipeline_id)
    WHERE phase NOT IN ('completed', 'cancelled');
CREATE INDEX handovers_created ON handovers (created_at DESC);

-- A non-executing unit of target capacity, counted like an execution
-- reservation. Never authorizes a start.
CREATE TABLE target_holds (
    handover_id TEXT PRIMARY KEY REFERENCES handovers (id),
    pipeline_id TEXT NOT NULL UNIQUE REFERENCES pipelines (id),
    worker_id   TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX target_holds_worker ON target_holds (worker_id);

-- Retired assignments. Their ids can never become current again.
CREATE TABLE assignment_history (
    assignment_id         TEXT PRIMARY KEY,
    pipeline_id           TEXT NOT NULL REFERENCES pipelines (id),
    assignment_generation BIGINT NOT NULL,
    worker_id             TEXT NOT NULL,
    origin                TEXT NOT NULL,
    assigned_at           TIMESTAMPTZ NOT NULL,
    retired_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    handover_id           TEXT NOT NULL REFERENCES handovers (id),
    UNIQUE (pipeline_id, assignment_generation)
);

-- Audit trail of every phase change.
CREATE TABLE handover_events (
    id          BIGSERIAL PRIMARY KEY,
    handover_id TEXT NOT NULL REFERENCES handovers (id),
    at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    phase       TEXT NOT NULL,
    message     TEXT NOT NULL
);
CREATE INDEX handover_events_handover ON handover_events (handover_id, id);

-- An assignment changes only by a cutover: next generation, fresh id.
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
       AND (NEW.worker_id, NEW.assignment_id, NEW.assigned_at, NEW.assignment_origin,
            NEW.placement, NEW.assignment_generation)
           IS DISTINCT FROM
           (OLD.worker_id, OLD.assignment_id, OLD.assigned_at, OLD.assignment_origin,
            OLD.placement, OLD.assignment_generation) THEN
        IF NEW.worker_id IS NULL
           OR NEW.assignment_generation IS DISTINCT FROM OLD.assignment_generation + 1
           OR NEW.assignment_id = OLD.assignment_id
           OR NEW.assignment_origin IS DISTINCT FROM 'handover'
           OR EXISTS (SELECT 1 FROM assignment_history h WHERE h.assignment_id = NEW.assignment_id)
           OR NOT EXISTS (SELECT 1 FROM assignment_history h
                          WHERE h.assignment_id = OLD.assignment_id) THEN
            RAISE EXCEPTION 'pipeline assignments change only by a handover cutover'
                USING ERRCODE = 'check_violation';
        END IF;
    END IF;
    IF OLD.source_cluster_id IS NOT NULL
       AND (NEW.source_cluster_id, NEW.slot_demand, NEW.slot_demand_basis)
           IS DISTINCT FROM (OLD.source_cluster_id, OLD.slot_demand, OLD.slot_demand_basis) THEN
        RAISE EXCEPTION 'resource declarations are immutable' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
