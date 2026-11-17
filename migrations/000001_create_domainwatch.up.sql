BEGIN;

CREATE TABLE jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status text NOT NULL DEFAULT 'uploading'
        CHECK (status IN ('uploading', 'queued', 'running', 'completed', 'failed', 'canceled')),
    total bigint NOT NULL DEFAULT 0 CHECK (total >= 0),
    processed bigint NOT NULL DEFAULT 0 CHECK (processed >= 0 AND processed <= total),
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    error_reason text,
    CHECK (status <> 'completed' OR processed = total),
    CHECK (
        (status IN ('completed', 'failed', 'canceled') AND finished_at IS NOT NULL)
        OR (status IN ('uploading', 'queued', 'running') AND finished_at IS NULL)
    )
);

CREATE INDEX jobs_queued_order_idx ON jobs (created_at, id) WHERE status = 'queued';
CREATE INDEX jobs_finished_at_idx ON jobs (finished_at, id)
    WHERE status IN ('completed', 'failed', 'canceled');

CREATE TABLE targets (
    job_id bigint NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    seq bigint NOT NULL CHECK (seq > 0),
    domain text NOT NULL,
    PRIMARY KEY (job_id, seq)
);

CREATE TABLE measurements (
    job_id bigint NOT NULL,
    seq bigint NOT NULL,
    domain text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN (
        'invalid_input', 'response_received', 'dns_error', 'connect_error',
        'tls_error', 'http_error', 'timeout', 'policy_denied', 'canceled'
    )),
    http_status integer CHECK (http_status BETWEEN 100 AND 599),
    started_at timestamptz,
    duration_ns bigint NOT NULL CHECK (duration_ns >= 0),
    remote_ip inet,
    PRIMARY KEY (job_id, seq),
    FOREIGN KEY (job_id, seq) REFERENCES targets (job_id, seq) ON DELETE CASCADE,
    CHECK (
        (outcome = 'response_received' AND http_status IS NOT NULL)
        OR (outcome <> 'response_received' AND http_status IS NULL)
    )
);

COMMIT;
