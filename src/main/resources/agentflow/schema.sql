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
    status          TEXT        NOT NULL DEFAULT 'PENDING'
                                CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED')),
    attempts        INT         NOT NULL DEFAULT 0,
    idempotency_key TEXT        NOT NULL UNIQUE,
    output          TEXT,
    error           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, name)
);

CREATE INDEX IF NOT EXISTS tasks_pending_idx ON tasks (id) WHERE status = 'PENDING';
