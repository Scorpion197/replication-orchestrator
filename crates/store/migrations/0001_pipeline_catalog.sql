-- Pipeline catalog and operator intent. Replication progress (slots, LSNs,
-- table sync state) is owned by ETL and PostgreSQL and is never stored here.
CREATE TABLE pipelines (
    id                    TEXT PRIMARY KEY,
    etl_pipeline_id       TEXT NOT NULL,
    publication           TEXT NOT NULL,
    source_profile        TEXT NOT NULL,
    source_scope          TEXT NOT NULL,
    state_profile         TEXT NOT NULL,
    state_scope           TEXT NOT NULL,
    destination_profile   TEXT NOT NULL,
    destination_scope     TEXT NOT NULL,
    destination_namespace TEXT NOT NULL,
    options               JSONB NOT NULL DEFAULT '{}'::jsonb,

    desired_state         TEXT NOT NULL DEFAULT 'stopped'
                          CHECK (desired_state IN ('running', 'stopped')),
    generation            BIGINT NOT NULL DEFAULT 1 CHECK (generation >= 1),

    failure_generation    BIGINT,
    failure_run           TEXT,
    failure_kind          TEXT,
    failure_message       TEXT,
    failure_cleanup       TEXT CHECK (failure_cleanup IN ('confirmed', 'unconfirmed')),
    failure_at            TIMESTAMPTZ,

    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pipelines_slot_namespace_key UNIQUE (source_scope, etl_pipeline_id),
    CONSTRAINT pipelines_state_namespace_key UNIQUE (state_scope, etl_pipeline_id),
    CONSTRAINT pipelines_destination_target_key UNIQUE (destination_scope, destination_namespace),
    CONSTRAINT pipelines_failure_complete CHECK (
        (failure_generation IS NULL) = (failure_kind IS NULL)
        AND (failure_generation IS NULL) = (failure_run IS NULL)
        AND (failure_generation IS NULL) = (failure_cleanup IS NULL)
        AND (failure_generation IS NULL) = (failure_at IS NULL)
    ),
    CONSTRAINT pipelines_failure_not_future CHECK (
        failure_generation IS NULL OR failure_generation <= generation
    )
);

-- Definitions are immutable and generations never regress, whatever client writes.
CREATE FUNCTION pipelines_guard_update() RETURNS trigger LANGUAGE plpgsql AS $$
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
    RETURN NEW;
END;
$$;

CREATE TRIGGER pipelines_guard_update
    BEFORE UPDATE ON pipelines
    FOR EACH ROW EXECUTE FUNCTION pipelines_guard_update();
