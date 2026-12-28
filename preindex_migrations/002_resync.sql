BEGIN;

-- Audit log for the automatic frontier resync watchdog.
-- A hard resync deliberately skips (old_top, new_top); the gap is recorded here.
CREATE TABLE IF NOT EXISTS preindex_resync_events (
    id bigserial PRIMARY KEY,
    run_id bigint REFERENCES preindex_runs(id),
    observed_at timestamptz NOT NULL DEFAULT now(),
    action text NOT NULL,
    trigger_item_id bigint,
    old_top bigint,
    new_top bigint,
    old_lookahead integer,
    new_lookahead integer,
    skipped_count bigint NOT NULL DEFAULT 0,
    detail text
);

CREATE INDEX IF NOT EXISTS preindex_resync_events_run_idx
    ON preindex_resync_events (run_id, observed_at DESC);

COMMIT;
