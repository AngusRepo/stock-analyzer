"""UI-only registry transport: retain the complete index and needed evidence.

Historical rows still count and keep every non-evidence column. Full evidence
is fetched for every row which either existing UI builder can return or use
for a decision/comparison. Admission and inference keep their full readers.
"""
import json
import re
from services import model_artifact_registry as registry


def evidence_ids(rows, pointers):
    needed = set()
    grouped = {}
    pointer_ids = {str(p.get('champion_artifact_id') or '') for p in pointers}
    versions = {(str(p.get('model_name') or ''), str(p.get('champion_version') or '')) for p in pointers}
    supported = {'oof_full_fit_release', 'manual_hotfix', 'timesfm_l175_l2_feature_release'}
    for row in rows:
        artifact = row['artifact_id']
        model = str(row.get('model_name') or 'unknown')
        if (artifact in pointer_ids or (model, str(row.get('version') or '')) in versions
                or (row.get('candidate_type') in supported and row.get('state') not in {'production', 'archived', 'rejected'})):
            needed.add(artifact)
        if (registry.is_production_artifact_model(model) and row.get('candidate_type') == 'oof_full_fit_release'
                and not registry._legacy_shadow_selection_row(row)):
            grouped.setdefault(model, []).append(row)
    for items in grouped.values():
        needed.add(max(items, key=registry._artifact_time_key)['artifact_id'])
    return needed


def list_workbench_artifacts(*, pointers, model_name=None, limit=200):
    client = registry.d1_client
    fields = [row['name'] for row in client.query('PRAGMA table_info(model_artifact_registry)', [])]
    if not fields or any(re.fullmatch('[a-zA-Z_][a-zA-Z_0-9]*', name) is None for name in fields):
        raise RuntimeError('model_pool_registry_schema_invalid')
    evidence = {'offline_evidence_json', 'live_evidence_json'}
    index_fields = [name for name in fields if name not in evidence]
    where, args = ('WHERE model_name = ?', [model_name]) if model_name else ('', [])
    rows = client.query('SELECT ' + ','.join(index_fields) + ' FROM model_artifact_registry '
        + where + ' ORDER BY updated_at DESC, created_at DESC LIMIT ?',
        [*args, max(1, min(int(limit or 100), 500))])
    needed = sorted(evidence_ids(rows, pointers))
    hydrated = {}
    for start in range(0, len(needed), 50):
        ids = needed[start:start + 50]
        full = client.query('SELECT * FROM model_artifact_registry WHERE artifact_id IN ('
            + ','.join('?' for _ in ids) + ')', ids)
        if {r['artifact_id'] for r in full} != set(ids) or len(full) != len(ids):
            raise RuntimeError('model_pool_registry_evidence_incomplete')
        hydrated.update((r['artifact_id'], r) for r in full)
    result = []
    for row in rows:
        full = hydrated.get(row['artifact_id'])
        if full is not None and any(full.get(k) != row.get(k) for k in index_fields):
            raise RuntimeError('model_pool_registry_index_changed')
        item = dict(full if full is not None else row)
        for key in ('offline_gate_failed_gates', 'offline_evidence_json', 'live_evidence_json'):
            raw = item.get(key)
            if isinstance(raw, str):
                try:
                    item[key] = registry._json_safe(json.loads(raw))
                except json.JSONDecodeError:
                    pass
        result.append(item)
    return result


# ── Card #954 (P1 learning Batch 5): PG-native SQL (additive; D1 unchanged) ──
#
# Replaces `PRAGMA table_info(model_artifact_registry)` with `pg_catalog.pg_attribute`
# (excluding PG-only `legacy_rowid`), and replaces `SELECT *` hydration with explicit columns.

MODEL_ARTIFACT_REGISTRY_COLUMNS_PG: tuple[str, ...] = (
    "artifact_id",
    "model_name",
    "version",
    "candidate_type",
    "state",
    "artifact_path",
    "metadata_path",
    "training_run_id",
    "training_manifest_path",
    "trained_from_snapshot",
    "evaluation_baseline_version",
    "final_compared_to",
    "feature_policy_version",
    "checksum",
    "source_run_date",
    "is_monthly",
    "offline_gate_status",
    "offline_gate_decision",
    "offline_gate_failed_gates",
    "offline_evidence_json",
    "live_gate_status",
    "live_evidence_json",
    "promotion_decision",
    "approval_state",
    "created_at",
    "updated_at",
)

MODEL_POOL_REGISTRY_COLUMNS_PG_SQL = """
SELECT a.attname AS name
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'learning'
   AND c.relname = 'model_artifact_registry'
   AND a.attnum > 0
   AND NOT a.attisdropped
   AND a.attname <> 'legacy_rowid'
 ORDER BY a.attnum ASC
""".strip()


def build_model_pool_registry_index_pg_sql(
    index_fields: list[str] | tuple[str, ...],
    *,
    has_model_name: bool = False,
) -> str:
    """Pure PG-native builder for `list_workbench_artifacts` index query.

    Matches SQLite EXPLAIN QUERY PLAN tie-breaking:
      - without `model_name`: full table scan (`legacy_rowid ASC`) + TEMP B-TREE -> `legacy_rowid ASC`.
      - with `model_name`: `idx_model_artifact_registry_model_state (model_name, state, updated_at)`
        + TEMP B-TREE -> `state ASC NULLS FIRST, legacy_rowid ASC`.
    """
    if not index_fields or any(re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", f) is None for f in index_fields):
        raise ValueError("model_pool_registry_schema_invalid")
    cols = ", ".join(index_fields)
    if has_model_name:
        return (
            f"SELECT {cols}\n"
            "  FROM learning.model_artifact_registry\n"
            " WHERE model_name = $1\n"
            " ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST,\n"
            "          state ASC NULLS FIRST, legacy_rowid ASC\n"
            " LIMIT $2"
        )
    return (
        f"SELECT {cols}\n"
        "  FROM learning.model_artifact_registry\n"
        " ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST,\n"
        "          legacy_rowid ASC\n"
        " LIMIT $1"
    )


def build_model_pool_registry_hydrate_pg_sql(id_count: int) -> str:
    """Pure PG-native builder for `list_workbench_artifacts` full-row hydration (explicit columns)."""
    n = int(id_count)
    if n <= 0:
        raise ValueError("model_pool_registry_hydrate_empty_ids")
    cols = ", ".join(MODEL_ARTIFACT_REGISTRY_COLUMNS_PG)
    placeholders = ", ".join(f"${i}" for i in range(1, n + 1))
    return (
        f"SELECT {cols}\n"
        "  FROM learning.model_artifact_registry\n"
        f" WHERE artifact_id IN ({placeholders})\n"
        " ORDER BY artifact_id ASC"
    )


def list_workbench_registry_columns_pg(query_pg_fn) -> list[str]:
    """PG16 counterpart to `PRAGMA table_info(model_artifact_registry)` (zero SQLite PRAGMA)."""
    fields = [str(row["name"]) for row in query_pg_fn(MODEL_POOL_REGISTRY_COLUMNS_PG_SQL, [])]
    if not fields or any(re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", name) is None for name in fields):
        raise RuntimeError("model_pool_registry_schema_invalid")
    return fields
