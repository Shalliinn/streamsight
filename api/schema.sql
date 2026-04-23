-- StreamSight Database Schema

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS events (
  id          BIGSERIAL PRIMARY KEY,
  event_id    TEXT UNIQUE NOT NULL,
  user_id     TEXT NOT NULL,
  event_type  TEXT NOT NULL,
  category    TEXT NOT NULL DEFAULT 'other',
  properties  JSONB DEFAULT '{}',
  session_id  TEXT,
  occurred_at TIMESTAMPTZ NOT NULL,
  processed_at TIMESTAMPTZ,
  created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_events_user      ON events(user_id, occurred_at DESC);
CREATE INDEX idx_events_type      ON events(event_type, occurred_at DESC);
CREATE INDEX idx_events_occurred  ON events(occurred_at DESC);

CREATE TABLE IF NOT EXISTS anomaly_alerts (
  id           BIGSERIAL PRIMARY KEY,
  user_id      TEXT NOT NULL,
  event_type   TEXT NOT NULL,
  count        BIGINT NOT NULL,
  window_start TIMESTAMPTZ,
  window_end   TIMESTAMPTZ,
  severity     TEXT CHECK (severity IN ('warning', 'critical')) DEFAULT 'warning',
  detected_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_anomaly_detected ON anomaly_alerts(detected_at DESC);
