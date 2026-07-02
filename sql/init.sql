CREATE TABLE IF NOT EXISTS processed_events (
  event_id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  amount DOUBLE PRECISION,
  event_time TIMESTAMPTZ NOT NULL,
  amount_bucket TEXT NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_processed_events_event_time
  ON processed_events (event_time);

CREATE INDEX IF NOT EXISTS idx_processed_events_user_id
  ON processed_events (user_id);
