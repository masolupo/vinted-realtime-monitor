-- Separate database for the item-ID frontier capture experiment.
-- Detection and enrichment are deliberately separate:
--   * first_seen_at is written as soon as GET /items/<id> redirects
--   * the item page is fetched later, from preindex_enrichment_queue

BEGIN;

CREATE TABLE IF NOT EXISTS preindex_runs (
    id bigserial PRIMARY KEY,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    host text NOT NULL DEFAULT '',
    pid integer,
    config jsonb NOT NULL DEFAULT '{}'::jsonb,
    stop_reason text
);

CREATE TABLE IF NOT EXISTS preindex_detections (
    item_id bigint PRIMARY KEY,
    first_seen_at timestamptz NOT NULL,
    first_http_status integer NOT NULL,
    first_location text,
    first_slug text,
    first_title text,
    first_duration_ms integer,
    first_proxy_label text,
    first_run_id bigint REFERENCES preindex_runs(id),
    discovery_phase text NOT NULL DEFAULT 'scan',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS preindex_detections_first_seen_idx
    ON preindex_detections (first_seen_at);
CREATE INDEX IF NOT EXISTS preindex_detections_run_idx
    ON preindex_detections (first_run_id);

CREATE TABLE IF NOT EXISTS preindex_probe_attempts (
    id bigserial PRIMARY KEY,
    run_id bigint REFERENCES preindex_runs(id),
    item_id bigint NOT NULL,
    observed_at timestamptz NOT NULL,
    outcome text NOT NULL,
    http_status integer,
    elapsed_ms integer,
    attempt_no integer,
    proxy_label text,
    error_code text
);

CREATE INDEX IF NOT EXISTS preindex_probe_attempts_item_idx
    ON preindex_probe_attempts (item_id, observed_at);
CREATE INDEX IF NOT EXISTS preindex_probe_attempts_time_idx
    ON preindex_probe_attempts (observed_at);
CREATE INDEX IF NOT EXISTS preindex_probe_attempts_outcome_idx
    ON preindex_probe_attempts (outcome, observed_at);

CREATE TABLE IF NOT EXISTS preindex_enrichment_queue (
    item_id bigint PRIMARY KEY REFERENCES preindex_detections(item_id) ON DELETE CASCADE,
    state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'running', 'done', 'failed')),
    attempts integer NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    locked_until timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS preindex_enrichment_queue_due_idx
    ON preindex_enrichment_queue (state, available_at);

CREATE TABLE IF NOT EXISTS preindex_item_snapshots (
    id bigserial PRIMARY KEY,
    item_id bigint NOT NULL REFERENCES preindex_detections(item_id) ON DELETE CASCADE,
    fetched_at timestamptz NOT NULL,
    final_url text NOT NULL,
    http_status integer NOT NULL,
    content_sha256 text NOT NULL,
    content_bytes integer NOT NULL,
    extractor_version text NOT NULL,
    raw_html text NOT NULL,
    payloads jsonb NOT NULL DEFAULT '[]'::jsonb,
    normalized jsonb NOT NULL DEFAULT '{}'::jsonb,
    response_meta jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (item_id, content_sha256)
);

CREATE INDEX IF NOT EXISTS preindex_item_snapshots_item_idx
    ON preindex_item_snapshots (item_id, fetched_at DESC);

COMMIT;
