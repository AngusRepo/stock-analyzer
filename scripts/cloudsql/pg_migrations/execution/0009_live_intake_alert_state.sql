-- pg-migrate: kind=additive
-- Paired with worker/domain-migrations/execution/0009_live_intake_alert_state.sql
-- R21 ops alert state: one row per alert, day and reason while the condition lasts.

CREATE TABLE IF NOT EXISTS "execution"."live_intake_alert_state_v1" (
  "alert" TEXT NOT NULL CHECK (char_length("alert") BETWEEN 1 AND 100),
  "alert_day" TEXT NOT NULL CHECK (char_length("alert_day") = 10),
  "reason" TEXT NOT NULL CHECK (char_length("reason") BETWEEN 1 AND 300),
  "token" TEXT NOT NULL CHECK (char_length("token") BETWEEN 1 AND 64),
  "writer" TEXT NOT NULL CHECK ("writer" = 'live_intake'),
  "updated_at" TEXT NOT NULL,
  PRIMARY KEY ("alert", "alert_day", "reason")
);
