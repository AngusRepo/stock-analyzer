-- Card #798 PR-C (SPEC v2 §10 #2): trial-import marker read by pg_retention_rehearse.ts.
-- Run by M1-c on the trial-import database after the trial import, before the rehearsal delete.
-- The marker shares the database with live learning data, so it always expires (at most 48 hours):
-- a marker left over from the trial import must never allow a delete after the real cutover.
CREATE TABLE IF NOT EXISTS sv_mirror.trial_import_marker_v1 (
  marker_id TEXT PRIMARY KEY,
  environment TEXT NOT NULL CHECK (environment IN ('staging', 'trial_import', 'local_test')),
  allow_rehearsal_delete BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
  expires_at TIMESTAMPTZ NOT NULL,
  CHECK (expires_at > created_at AND expires_at <= created_at + INTERVAL '48 hours')
);
-- Example: INSERT INTO sv_mirror.trial_import_marker_v1 (marker_id, environment, allow_rehearsal_delete, expires_at)
--          VALUES ('trial-20270102', 'trial_import', true, CURRENT_TIMESTAMP + INTERVAL '12 hours');
