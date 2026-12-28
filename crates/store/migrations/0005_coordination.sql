-- Milestone 6: shared coordination for several controller replicas.

-- Logical worker commands (the outbox). A row exists before any attempt to
-- send it; `may_have_escaped` is set when an attempt is claimed and never reset.
-- `resolved` is bookkeeping (the effect was observed); only superseded is final.
CREATE TABLE commands (
    command_id            TEXT PRIMARY KEY,
    kind                  TEXT NOT NULL CHECK (kind IN ('apply', 'retire')),
    pipeline_id           TEXT NOT NULL REFERENCES pipelines (id),
    assignment_id         TEXT NOT NULL,
    assignment_generation BIGINT NOT NULL,
    worker_id             TEXT NOT NULL,
    incarnation           TEXT NOT NULL,
    -- Intent generation of an apply command; 0 for a retirement.
    generation            BIGINT NOT NULL CHECK (generation >= 0),
    intent                TEXT CHECK (intent IN ('running', 'stopped')),
    handover_id           TEXT,
    -- The exact request bytes. Immutable once set.
    payload               BYTEA,
    state                 TEXT NOT NULL DEFAULT 'ready' CHECK (state IN ('ready', 'claimed',
                              'awaiting_observation', 'superseded_unsent', 'superseded',
                              'resolved')),
    may_have_escaped      BOOLEAN NOT NULL DEFAULT false,
    attempt               INT NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    claimed_by            TEXT,
    claim_expires_at      TIMESTAMPTZ,
    -- Worker inventory sequence the latest attempt was based on.
    observed_sequence     BIGINT NOT NULL DEFAULT 0,
    next_attempt_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_outcome          TEXT,
    migrated              BOOLEAN NOT NULL DEFAULT false,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at           TIMESTAMPTZ,
    CHECK ((kind = 'apply') = (intent IS NOT NULL)),
    CHECK ((kind = 'retire') = (handover_id IS NOT NULL)),
    CHECK (state <> 'claimed' OR claim_expires_at IS NOT NULL),
    CHECK (attempt = 0 OR may_have_escaped),
    CHECK (state <> 'superseded_unsent' OR NOT may_have_escaped)
);
CREATE INDEX commands_pending ON commands (created_at)
    WHERE state IN ('ready', 'claimed', 'awaiting_observation');
CREATE INDEX commands_pipeline ON commands (pipeline_id, created_at);

CREATE FUNCTION commands_guard_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.command_id, NEW.kind, NEW.pipeline_id, NEW.assignment_id, NEW.assignment_generation,
        NEW.worker_id, NEW.incarnation, NEW.generation, NEW.intent, NEW.handover_id, NEW.created_at)
       IS DISTINCT FROM
       (OLD.command_id, OLD.kind, OLD.pipeline_id, OLD.assignment_id, OLD.assignment_generation,
        OLD.worker_id, OLD.incarnation, OLD.generation, OLD.intent, OLD.handover_id, OLD.created_at)
    THEN
        RAISE EXCEPTION 'command identities are immutable' USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.payload IS NOT NULL AND NEW.payload IS DISTINCT FROM OLD.payload THEN
        RAISE EXCEPTION 'command payloads are immutable' USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.may_have_escaped AND NOT NEW.may_have_escaped THEN
        RAISE EXCEPTION 'may_have_escaped is sticky' USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.attempt < OLD.attempt THEN
        RAISE EXCEPTION 'command attempts cannot regress' USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.state IN ('superseded_unsent', 'superseded') AND NEW.state <> OLD.state THEN
        RAISE EXCEPTION 'superseded commands cannot be reopened' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER commands_guard_update BEFORE UPDATE ON commands
    FOR EACH ROW EXECUTE FUNCTION commands_guard_update();

-- Claims, attempt results and late results of older attempts.
CREATE TABLE command_events (
    id         BIGSERIAL PRIMARY KEY,
    command_id TEXT NOT NULL REFERENCES commands (command_id),
    attempt    INT NOT NULL,
    controller TEXT NOT NULL,
    event      TEXT NOT NULL,
    detail     TEXT NOT NULL DEFAULT '',
    at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX command_events_command ON command_events (command_id, id);

-- The latest accepted complete snapshot per worker, from any controller.
CREATE TABLE worker_observations (
    worker_id   TEXT PRIMARY KEY,
    incarnation TEXT NOT NULL,
    sequence    BIGINT NOT NULL,
    -- Database time of the poll's start: the snapshot is at most this old.
    sampled_at  TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    observed_by TEXT NOT NULL,
    info        BYTEA NOT NULL,
    inventory   BYTEA NOT NULL
);

-- Sticky recovery blocker: another incarnation answered for this worker.
-- Cleared only by an explicit recovery.
ALTER TABLE workers
    ADD COLUMN blocked_incarnation TEXT,
    ADD COLUMN blocked_at          TIMESTAMPTZ,
    ADD COLUMN blocked_by          TEXT;

-- Management request idempotency. Written in the mutation's transaction.
CREATE TABLE api_requests (
    scope       TEXT NOT NULL,
    key         TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    status      INT NOT NULL,
    response    JSONB NOT NULL,
    controller  TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);

-- Controller replicas, for diagnostics only. No authority comes from a row.
CREATE TABLE controllers (
    incarnation     TEXT PRIMARY KEY,
    replica_id      TEXT NOT NULL,
    version         TEXT NOT NULL,
    config_revision TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    stopped_at      TIMESTAMPTZ
);

-- The one adopted configuration (roster, profiles, budgets). Controllers
-- with another revision do not mutate.
CREATE TABLE control_config (
    id               BOOLEAN PRIMARY KEY DEFAULT true CHECK (id),
    revision         TEXT NOT NULL,
    protocol_version INT NOT NULL,
    adopted_by       TEXT NOT NULL,
    adopted_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- M5 dispatch records become possibly escaped commands. One whose
-- assignment is no longer current is kept as superseded history.
INSERT INTO commands (command_id, kind, pipeline_id, assignment_id, assignment_generation,
                      worker_id, incarnation, generation, intent, state, may_have_escaped,
                      attempt, migrated, last_outcome)
SELECT d.command_id, 'apply', d.pipeline_id, COALESCE(p.assignment_id, ''),
       COALESCE(p.assignment_generation, 0), d.worker_id, d.incarnation, d.generation, d.intent,
       CASE WHEN p.assignment_id IS NOT NULL AND starts_with(d.command_id, p.assignment_id || '/')
            THEN 'awaiting_observation' ELSE 'superseded' END,
       true, 1, true, 'migrated from an M5 dispatch record'
FROM dispatches d JOIN pipelines p ON p.id = d.pipeline_id
ON CONFLICT (command_id) DO NOTHING;

-- Retirements that may have been sent. Only an unfinished one stays pending.
INSERT INTO commands (command_id, kind, pipeline_id, assignment_id, assignment_generation,
                      worker_id, incarnation, generation, handover_id, state, may_have_escaped,
                      attempt, migrated, last_outcome)
SELECT h.retire_command_id, 'retire', h.pipeline_id, h.origin_assignment_id,
       h.origin_assignment_generation, h.origin_worker_id, h.origin_incarnation, 0, h.id,
       CASE WHEN h.phase = 'retiring_origin' THEN 'awaiting_observation' ELSE 'resolved' END,
       true, 1, true, 'migrated from an M5 retirement dispatch'
FROM handovers h WHERE h.retire_command_id IS NOT NULL
ON CONFLICT (command_id) DO NOTHING;
