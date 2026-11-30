-- R33 monthly roster selection evidence (absolute-per-model-gate-v1): one row per cohort, written once by
-- the monthly lifecycle after the GCS receipt r33/monthly_candidates/<cohort>/roster_selection.json is
-- sealed (the receipt owns the decision; this row is its read model for /v1/models/roster and Grafana).
-- Excluded candidates have no model_artifact_registry row, so their per-gate evidence lives here.
-- One small row per month; no promotion, no pointer, no serving effect.
CREATE TABLE IF NOT EXISTS r33_roster_selection_v1 (
  cohort_id TEXT PRIMARY KEY CHECK(length(trim(cohort_id)) > 0),
  manifest_checksum TEXT NOT NULL CHECK(length(manifest_checksum) = 64),
  knowledge_cutoff_date TEXT NOT NULL CHECK(length(knowledge_cutoff_date) = 10),
  schema_version TEXT NOT NULL CHECK(schema_version = 'r33-roster-selection-evidence-v1'),
  status TEXT NOT NULL CHECK(status IN ('selected','fail_closed')),
  selected_json TEXT NOT NULL CHECK(json_valid(selected_json) AND json_type(selected_json) = 'array'),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  receipt_path TEXT NOT NULL CHECK(length(trim(receipt_path)) > 0),
  receipt_checksum TEXT NOT NULL CHECK(length(receipt_checksum) = 64),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK((status = 'selected') = (json_array_length(selected_json) > 0))
);

CREATE INDEX IF NOT EXISTS idx_r33_roster_selection_latest
  ON r33_roster_selection_v1(knowledge_cutoff_date DESC, created_at DESC);
