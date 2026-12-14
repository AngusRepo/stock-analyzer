-- Card #668 (SPEC §1.1 + §8.2): expected artifact digests stored in ops D1 (separate trust domain from GCS).
-- Reads and writes use exact PRIMARY KEY (artifact_path, generation) equality.
CREATE TABLE IF NOT EXISTS artifact_expected_digests_v1 (
  artifact_path TEXT NOT NULL,
  generation    TEXT NOT NULL CHECK (generation GLOB '[0-9]*'),
  sha256        TEXT NOT NULL CHECK (length(sha256) = 64),
  artifact_kind TEXT NOT NULL,
  source_ref    TEXT NOT NULL,
  registered_by TEXT NOT NULL,
  created_at    TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (artifact_path, generation)
) WITHOUT ROWID;
