-- Milestone 3: static worker bindings, dispatch correlation and worker
-- authorization. Existing pipelines migrate as unassigned.
ALTER TABLE pipelines
    ADD COLUMN worker_id     TEXT,
    ADD COLUMN assignment_id TEXT,
    ADD COLUMN assigned_at   TIMESTAMPTZ,
    ADD CONSTRAINT pipelines_assignment_complete CHECK (
        (worker_id IS NULL) = (assignment_id IS NULL)
        AND (worker_id IS NULL) = (assigned_at IS NULL)
    );

-- The worker process identity allowed to receive commands. Changed only by
-- first contact (empty inventory) or explicit operator recovery.
CREATE TABLE workers (
    id                     TEXT PRIMARY KEY,
    authorized_incarnation TEXT NOT NULL,
    authorized_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    previous_incarnation   TEXT,
    recovery_reason        TEXT,
    recovered_at           TIMESTAMPTZ
);

-- Latest command that may have been sent per pipeline, written before sending.
CREATE TABLE dispatches (
    pipeline_id   TEXT PRIMARY KEY REFERENCES pipelines (id),
    worker_id     TEXT NOT NULL,
    incarnation   TEXT NOT NULL,
    generation    BIGINT NOT NULL CHECK (generation >= 1),
    intent        TEXT NOT NULL CHECK (intent IN ('running', 'stopped')),
    command_id    TEXT NOT NULL,
    dispatched_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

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
       AND (NEW.worker_id, NEW.assignment_id, NEW.assigned_at)
           IS DISTINCT FROM (OLD.worker_id, OLD.assignment_id, OLD.assigned_at) THEN
        RAISE EXCEPTION 'pipeline assignments are immutable' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
