CREATE TABLE IF NOT EXISTS workflow_runs (
    id          UUID        PRIMARY KEY,
    workflow    TEXT        NOT NULL,
    input       TEXT,
    status      TEXT        NOT NULL DEFAULT 'RUNNING'
                            CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tasks (
    id              BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          UUID        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    name            TEXT        NOT NULL,
    status          TEXT        NOT NULL
                                CHECK (status IN ('BLOCKED', 'PENDING', 'RUNNING',
                                                  'SUCCEEDED', 'DEAD', 'SKIPPED')),
    -- parents that have not succeeded yet; the task is BLOCKED until this reaches 0
    remaining_parents INT       NOT NULL CHECK (remaining_parents >= 0),
    attempts        INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL CHECK (max_attempts >= 1),
    -- a pending task is not taken before this time; a retry moves it into the future
    run_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- who is running the task, and until when it is theirs unless the heartbeat renews it
    lease_owner     TEXT,
    lease_until     TIMESTAMPTZ,
    -- goes up on every claim; only the latest claim may save a result
    fencing_token   BIGINT      NOT NULL DEFAULT 0,
    idempotency_key TEXT        NOT NULL UNIQUE,
    output          TEXT,
    error           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, name)
);

CREATE TABLE IF NOT EXISTS task_dependencies (
    parent_id BIGINT NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    child_id  BIGINT NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    PRIMARY KEY (parent_id, child_id)
);

CREATE INDEX IF NOT EXISTS tasks_ready_idx ON tasks (run_at, id) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS tasks_lease_idx ON tasks (lease_until) WHERE status = 'RUNNING';
