CREATE TABLE IF NOT EXISTS namespaces (
    name     TEXT   PRIMARY KEY,
    revision BIGINT NOT NULL
);

-- value usa JSON, e não JSONB, para devolver exatamente o texto recebido.
CREATE TABLE IF NOT EXISTS toggles (
    namespace   TEXT        NOT NULL REFERENCES namespaces (name),
    key         TEXT        NOT NULL,
    type        TEXT        NOT NULL CHECK (type IN ('bool', 'string', 'number', 'json')),
    value       JSON        NOT NULL,
    description TEXT        NOT NULL DEFAULT '',
    revision    BIGINT      NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace, key)
);

-- Estado efêmero: cada réplica republica as próprias linhas periodicamente.
CREATE UNLOGGED TABLE IF NOT EXISTS client_sessions (
    session_id      TEXT        PRIMARY KEY,
    replica_id      TEXT        NOT NULL,
    namespace       TEXT        NOT NULL,
    client_id       TEXT        NOT NULL,
    sent_revision   BIGINT      NOT NULL,
    acked_revision  BIGINT      NOT NULL,
    last_ack_at     TIMESTAMPTZ,
    nacked_revision BIGINT,
    nack_error      TEXT        NOT NULL,
    connected_at    TIMESTAMPTZ NOT NULL,
    reported_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS client_sessions_namespace ON client_sessions (namespace);
CREATE INDEX IF NOT EXISTS client_sessions_replica ON client_sessions (replica_id);
