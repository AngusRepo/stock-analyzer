"""R33-NEW-15: switch Paper to the R33 roster strategy in five go-gated steps.

kv-config -> admission -> grant -> r33-row -> promotion. `prepare` builds every value
from read-only inputs; nothing here writes. Each step names one write with its before
and after value, so a step runs only when the live state is exactly what the previous
step left, and rollback is the same write reversed. The promotion step is the original
atomic publisher (one champion pointer and one registry row per roster model, 1 ensemble
pointer: 4+4+1 for the four-model roster); this module never writes a pointer itself.
The roster is the sealed bundle's (its serving table's model_order). ml:adaptive_params
meta_layer is not written or compared: its roster fields are a descriptive echo (Q7 A).
"""
from copy import deepcopy
import math
import time

from services.paired_nav_journal import digest

SCHEMA = 'r33-cutover-switch-packet-v1'
STEPS = ('kv-config', 'admission', 'grant', 'r33-row', 'promotion')
IDENTITY_KEYS = ('artifact_id', 'cohort_id', 'payload_checksum', 'base_artifact_set_checksum')
EXIT_FIELDS = ('swingHardStopPct', 'swingMaxHoldSessions')
READBACK_WINDOW_SECONDS = 90
READBACK_INTERVAL_SECONDS = 5
CONFIG_CHANGES_SCHEMA = 'r33-cutover-config-changes-v1'
LOSS_GUARD_PATH = 'trading:config.circuit.lossGuard'
LOSS_GUARD_FIELDS = ('lookbackSessions', 'releaseAfterSessions', 'channel', 'minimumLossValue',
                     'minimumClosedTrades', 'maximumClosedTrades', 'scale')
NONREGRESSION_KIND = 'l3_monthly_nonregression'
NONREGRESSION_PREFIX = 'r33/auto_promotion'
NONREGRESSION_NAME = 'nonregression_series.json'
NONREGRESSION_PROVENANCE_NAME = 'nonregression_provenance.json'
NONREGRESSION_PROVENANCE_SCHEMA = 'r33-l3-nonregression-provenance-v1'
NONREGRESSION_SCHEMA = 'r33-cutover-nonregression-v1'
# Wei 12/21 Q3 & 12/22 AQ: nonregression thresholds (hac_level, min_upper, min_paired_days,
# recipe_bh_q, recipe_net_excess_insufficient) have a single owner in the policy file
# (r33_auto_promotion_policy.json); never hardcoded here.
_NONREGRESSION_TOP_KEYS = frozenset({'kind', 'cohort_id', 'lifecycle_receipt_sha256', 'series'})
_NONREGRESSION_SERIES_KEYS = frozenset({'check', 'member', 'metric', 'days'})
_NONREGRESSION_DAY_KEYS = frozenset({'date', 'diff'})
_NONREGRESSION_METRICS = ('net_excess', 'residual_ic')


def _fail(reason):
    return RuntimeError('r33_switch:' + reason)


def l3_identity(row):
    return {'schema_version': 'paired-nav-formal-ml-baseline-v1', **{k: row[k] for k in IDENTITY_KEYS}}


def ensemble_from_bundle(bundle, *, bundle_path, bundle_sha256, serving_table):
    """The R33 object (slice A section 2) from the sealed monthly bundle and its cross-fit table."""
    from services.r33_crossfit_serving import validate_serving
    from services.r33_ensemble import build_ensemble
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX, BUNDLE_SCHEMA, PROMOTION_DECISION
    checks = bundle.get('oof_checks') or {}
    if (bundle.get('schema_version') != BUNDLE_SCHEMA or bundle.get('status') != 'sealed'
            or bundle.get('promotion_decision') != PROMOTION_DECISION
            or bundle_path != f"{BUNDLE_PREFIX}/{bundle.get('cohort_id')}/bundle.json"
            or checks.get('status') != 'pass' or checks.get('pit_certified') is not True):
        raise _fail('bundle_not_sealed_pass')
    source_checksum = bundle['calibration']['payload_checksum']
    validate_serving(serving_table, source_checksum=source_checksum)
    return build_ensemble(
        cohort_id=bundle['cohort_id'], base_artifacts=bundle['artifacts'], serving_calibration=serving_table,
        source_bundle={'path': bundle_path, 'sha256': bundle_sha256, 'manifest_checksum': bundle['manifest_checksum'],
                       'oof_checks_checksum': checks['checksum'], 'source_calibration_checksum': source_checksum},
        validation={'decision': 'PASS', 'oof_checks_status': checks['status'], 'pit_certified': True,
                    'pit_certification_sha256': checks['pit_certification_sha256']})


def ensemble_row(ensemble, bundle, *, archive_uri):
    """The active8_ensemble_artifacts_v1 row for an R33 object (read by _validate_r33_row).

    schema_version is the table's row-format version: the column admits only the existing
    ARTIFACT_SCHEMA_VERSION, so an R33 row keeps it and the payload carries its own
    r33-roster-ensemble-v1 (Wei 10/29: no migration). knowledge_cutoff_date is the bundle's
    last full-fit signal date. archive_uri names the sealed, write-once bundle the object is
    rebuilt from byte for byte.
    """
    import json
    from services.ensemble_v2 import ARTIFACT_SCHEMA_VERSION
    from services.paired_nav_l3_candidate import _validate_r33_row
    row = {'artifact_id': ensemble['artifact_id'], 'cohort_id': ensemble['cohort_id'],
           'training_run_id': bundle['training_run_id'], 'knowledge_cutoff_date': bundle['full_fit_signal_date_max'],
           'schema_version': ARTIFACT_SCHEMA_VERSION, 'payload_json': json.dumps(ensemble, sort_keys=True),
           'payload_checksum': ensemble['payload_checksum'],
           'base_artifact_set_checksum': ensemble['base_artifact_set_checksum'],
           'validation_decision': ensemble['validation']['decision'],
           'validation_json': json.dumps(ensemble['validation'], sort_keys=True), 'archive_uri': archive_uri}
    _validate_r33_row(row, ensemble)
    return row


def check_oof_checks_report(raw: bytes, bundle) -> dict:
    """The sealed OOF checks behind the bundle are the v3 gate (C1 cost line and C2 net of cost);
    a v1/v2 receipt never admits a cutover (HB1105 R1: r33_oof_checks must not regress)."""
    import hashlib
    import json
    checks = bundle.get('oof_checks') or {}
    if hashlib.sha256(raw).hexdigest() != checks.get('checksum'):
        raise _fail('oof_checks_not_the_sealed_receipt')
    report = json.loads(raw)
    oof_checks_receipt(report, checksum=checks['checksum'])
    return report


OOF_CHECKS_GATES = ('crossfit_above_cost', 'net_of_cost')


def oof_checks_receipt(report, *, checksum) -> dict:
    """What the packet records of the sealed v3 receipt (the bytes were checked against `checksum`)."""
    from services.r33_oof_checks import SCHEMA as OOF_CHECKS_SCHEMA
    result = (report or {}).get('result') or {}
    gates = ((result.get('checks') or {}).get('inversion') or {}).get('gates') or {}
    if (result.get('schema_version') != OOF_CHECKS_SCHEMA or 'gate_cost' not in report
            or not set(OOF_CHECKS_GATES) <= set(gates)):
        raise _fail('oof_checks_schema_stale')
    return {'schema_version': OOF_CHECKS_SCHEMA, 'checksum': checksum, 'gates': sorted(gates)}


def check_packet_oof_checks(recorded, *, evidence, ensemble) -> None:
    """validate_packet: the recorded receipt is v3 and is the one the bundle, grant and ensemble name."""
    from services.r33_oof_checks import SCHEMA as OOF_CHECKS_SCHEMA
    checksum = evidence['candidate_bundle']['oof_checks_checksum']
    if (not isinstance(recorded, dict) or recorded.get('schema_version') != OOF_CHECKS_SCHEMA
            or not set(OOF_CHECKS_GATES) <= set(recorded.get('gates') or ())
            or recorded.get('checksum') != checksum
            or ensemble['source_bundle']['oof_checks_checksum'] != checksum):
        raise _fail('packet_oof_checks_not_the_sealed_v3_receipt')


def nonregression_path(cohort_id: str) -> str:
    """Fixed GCS object path of a cohort's sealed #619 nonregression series (never caller-chosen)."""
    if not isinstance(cohort_id, str) or not cohort_id.strip():
        raise _fail('nonregression_cohort_id_invalid')
    return f'{NONREGRESSION_PREFIX}/{cohort_id}/{NONREGRESSION_NAME}'


def nonregression_provenance_path(cohort_id: str) -> str:
    """Fixed GCS object path of a cohort's sealed nonregression provenance (never caller-chosen)."""
    if not isinstance(cohort_id, str) or not cohort_id.strip():
        raise _fail('nonregression_cohort_id_invalid')
    return f'{NONREGRESSION_PREFIX}/{cohort_id}/{NONREGRESSION_PROVENANCE_NAME}'


def _is_hex_sha256(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(ch in '0123456789abcdef' for ch in value)


def _reject_json_constant(token: str):
    raise ValueError(f'non_finite_json_constant:{token}')


def _validate_nonregression_thresholds(*, hac_level, min_upper, min_paired_days,
                                       recipe_bh_q, recipe_net_excess_insufficient) -> tuple[float, float, int, float, str]:
    from services.r33_degradation_check import VALID_RECIPE_NET_EXCESS_INSUFFICIENT
    if type(hac_level) not in (int, float) or not math.isfinite(hac_level) or not (0.0 < float(hac_level) < 1.0):
        raise _fail('nonregression_threshold_invalid:hac_level')
    if type(min_upper) not in (int, float) or not math.isfinite(min_upper):
        raise _fail('nonregression_threshold_invalid:min_upper')
    if type(min_paired_days) is not int or min_paired_days < 2:
        raise _fail('nonregression_threshold_invalid:min_paired_days')
    if type(recipe_bh_q) not in (int, float) or not math.isfinite(recipe_bh_q) or not (0.0 < float(recipe_bh_q) <= 1.0):
        raise _fail('nonregression_threshold_invalid:recipe_bh_q')
    if not isinstance(recipe_net_excess_insufficient, str) or recipe_net_excess_insufficient not in VALID_RECIPE_NET_EXCESS_INSUFFICIENT:
        raise _fail('nonregression_threshold_invalid:recipe_net_excess_insufficient')
    return float(hac_level), float(min_upper), int(min_paired_days), float(recipe_bh_q), recipe_net_excess_insufficient


def _parse_nonregression_thresholds(thresholds) -> tuple[float, float, int, float, str]:
    """Fail-closed extraction of v2 non-regression thresholds from a policy or threshold dict."""
    if not isinstance(thresholds, dict):
        raise _fail('nonregression_thresholds_required')
    from services.r33_degradation_check import extract_nonregression_thresholds
    try:
        norm = extract_nonregression_thresholds(thresholds)
    except ValueError as exc:
        raise _fail('nonregression_thresholds_invalid:' + str(exc)) from exc
    return _validate_nonregression_thresholds(
        hac_level=norm['hac_level'],
        min_upper=norm['min_upper_bound'],
        min_paired_days=norm['min_paired_days'],
        recipe_bh_q=norm['recipe_bh_q'],
        recipe_net_excess_insufficient=norm['recipe_net_excess_insufficient'],
    )


def _normalize_serving_models(models, *, reason: str) -> list[str]:
    if not isinstance(models, (list, tuple)) or not models:
        raise _fail(reason)
    if any(not isinstance(m, str) or not m.strip() for m in models):
        raise _fail(reason)
    if len(set(models)) != len(models):
        raise _fail(reason)
    from services.alpha_model_roster import r33_slot_order, validate_r33_roster
    try:
        return list(validate_r33_roster(r33_slot_order(models)))
    except ValueError as exc:
        raise _fail(reason) from exc


def check_nonregression_provenance(
    raw: bytes | None,
    *,
    series_sha256: str,
    cohort_id: str,
    prev_cohort_id: str,
    serving_models,
) -> dict:
    """Pure fail-closed verifier of nonregression_provenance.json (SPEC A4).

    Checks:
    1. outputs.series_sha256 == series_sha256;
    2. prev_cohort_id == live pointer's cohort_id;
    3. serving_models == live bundle's serving model list;
    plus schema_version and new_cohort_id binding.
    """
    import hashlib
    import json

    if raw is None or not isinstance(raw, (bytes, bytearray)):
        raise _fail('nonregression_provenance_required')
    raw_bytes = bytes(raw)
    if not _is_hex_sha256(series_sha256):
        raise _fail('nonregression_sha256_required')
    if not isinstance(cohort_id, str) or not cohort_id.strip():
        raise _fail('nonregression_cohort_id_invalid')
    if not isinstance(prev_cohort_id, str) or not prev_cohort_id.strip():
        raise _fail('nonregression_prev_cohort_id_invalid')
    expected_serving = _normalize_serving_models(serving_models, reason='nonregression_serving_models_invalid')

    try:
        text = raw_bytes.decode('utf-8')
        doc = json.loads(text, parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise _fail('nonregression_provenance_not_json') from exc
    if not isinstance(doc, dict) or doc.get('schema_version') != NONREGRESSION_PROVENANCE_SCHEMA:
        raise _fail('nonregression_provenance_schema')
    if doc.get('new_cohort_id') != cohort_id:
        raise _fail('nonregression_provenance_cohort_mismatch')
    outputs = doc.get('outputs')
    if not isinstance(outputs, dict) or outputs.get('series_sha256') != series_sha256:
        raise _fail('nonregression_provenance_series_sha_mismatch')
    if doc.get('prev_cohort_id') != prev_cohort_id:
        raise _fail('nonregression_provenance_prev_cohort_mismatch')
    raw_serving = doc.get('serving_models')
    try:
        prov_serving = _normalize_serving_models(raw_serving, reason='nonregression_provenance_serving_models_mismatch')
    except RuntimeError:
        raise _fail('nonregression_provenance_serving_models_mismatch')
    if prov_serving != expected_serving:
        raise _fail('nonregression_provenance_serving_models_mismatch')

    return {
        'schema_version': NONREGRESSION_PROVENANCE_SCHEMA,
        'path': nonregression_provenance_path(cohort_id),
        'sha256': hashlib.sha256(raw_bytes).hexdigest(),
        'new_cohort_id': cohort_id,
        'prev_cohort_id': prev_cohort_id,
        'serving_models': expected_serving,
        'series_sha256': series_sha256,
        'provenance_text': text,
    }


def check_nonregression_receipt(raw: bytes | None, *, expected_sha256: str | None, cohort_id: str,
                                bundle_sha256: str, roster, hac_level: float, min_upper: float,
                                min_paired_days: int, recipe_bh_q: float,
                                recipe_net_excess_insufficient: str) -> dict:
    """Pure fail-closed verifier of #619/#907 nonregression_series.json using the shared v2 evaluator.

    Thresholds (hac_level, min_upper, min_paired_days, recipe_bh_q, recipe_net_excess_insufficient)
    are required policy-driven inputs (Wei 12/21 Q3 & 12/22 AQ). Delegates rule evaluation directly
    to services.r33_degradation_check.evaluate_nonregression_series (SPEC A1).
    """
    from datetime import date
    import hashlib
    import json
    from services.r33_degradation_check import evaluate_nonregression_series

    (hac_level_val, min_upper_val, min_days_val,
     bh_q_val, insuff_policy_val) = _validate_nonregression_thresholds(
        hac_level=hac_level,
        min_upper=min_upper,
        min_paired_days=min_paired_days,
        recipe_bh_q=recipe_bh_q,
        recipe_net_excess_insufficient=recipe_net_excess_insufficient,
    )
    if raw is None or not isinstance(raw, (bytes, bytearray)):
        raise _fail('nonregression_receipt_required')
    raw_bytes = bytes(raw)
    if not _is_hex_sha256(expected_sha256):
        raise _fail('nonregression_sha256_required')
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha != expected_sha256:
        raise _fail('nonregression_sha256_mismatch')
    try:
        text = raw_bytes.decode('utf-8')
        doc = json.loads(text, parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise _fail('nonregression_receipt_not_json') from exc
    if not isinstance(doc, dict):
        raise _fail('nonregression_receipt_schema:root')
    if set(doc) != _NONREGRESSION_TOP_KEYS:
        missing = sorted(_NONREGRESSION_TOP_KEYS - set(doc))
        extra = sorted(set(doc) - _NONREGRESSION_TOP_KEYS)
        detail = 'missing:' + ','.join(missing) if missing else 'extra:' + ','.join(extra)
        raise _fail('nonregression_receipt_schema:' + detail)
    if doc['kind'] != NONREGRESSION_KIND:
        raise _fail('nonregression_receipt_schema:kind')
    if doc['cohort_id'] != cohort_id:
        raise _fail('nonregression_receipt_stale:cohort_id')
    if doc['lifecycle_receipt_sha256'] != bundle_sha256:
        raise _fail('nonregression_receipt_stale:lifecycle_receipt_sha256')
    series = doc['series']
    if not isinstance(series, list):
        raise _fail('nonregression_receipt_schema:series')

    roster_list = list(roster)
    roster_set = set(roster_list)
    seen: set[tuple[str, str | None, str]] = set()
    comp_metrics: set[str] = set()
    recipe_by_member: dict[str, set[str]] = {}
    validated_series: list[dict] = []

    for item in series:
        if not isinstance(item, dict) or set(item) != _NONREGRESSION_SERIES_KEYS:
            raise _fail('nonregression_receipt_schema:series')
        check, member, metric, days = item['check'], item['member'], item['metric'], item['days']
        if check not in ('composition', 'recipe'):
            raise _fail('nonregression_receipt_schema:series.check')
        if metric not in _NONREGRESSION_METRICS:
            raise _fail('nonregression_receipt_schema:series.metric')
        if check == 'composition':
            if member is not None:
                raise _fail('nonregression_receipt_schema:series.member')
        else:
            if not isinstance(member, str) or not member.strip():
                raise _fail('nonregression_receipt_schema:series.member')
            if member not in roster_set:
                raise _fail('nonregression_recipe_member_not_in_roster:' + member)
        key = (check, member, metric)
        if key in seen:
            raise _fail('nonregression_series_duplicate')
        seen.add(key)
        if not isinstance(days, list):
            raise _fail('nonregression_receipt_schema:series.days')

        label = f"{check}:{member if member is not None else '-'}:{metric}"
        clean_days: list[dict] = []
        prev_day: str | None = None
        for row in days:
            if not isinstance(row, dict) or set(row) != _NONREGRESSION_DAY_KEYS:
                raise _fail('nonregression_receipt_schema:series.days.day')
            day_str, diff_val = row['date'], row['diff']
            if not isinstance(day_str, str) or len(day_str) != 10:
                raise _fail('nonregression_series_invalid:' + label)
            try:
                if date.fromisoformat(day_str).isoformat() != day_str:
                    raise _fail('nonregression_series_invalid:' + label)
            except ValueError as exc:
                raise _fail('nonregression_series_invalid:' + label) from exc
            if prev_day is not None and day_str <= prev_day:
                raise _fail('nonregression_series_invalid:' + label)
            prev_day = day_str
            if type(diff_val) not in (int, float) or not math.isfinite(diff_val):
                raise _fail('nonregression_series_invalid:' + label)
            clean_days.append({'date': day_str, 'diff': float(diff_val)})

        validated_series.append({'check': check, 'member': member, 'metric': metric, 'days': clean_days})
        if check == 'composition':
            comp_metrics.add(metric)
        else:
            recipe_by_member.setdefault(member, set()).add(metric)

    if comp_metrics != set(_NONREGRESSION_METRICS):
        raise _fail('nonregression_kind_missing:composition')
    for member, ms in sorted(recipe_by_member.items()):
        if ms != set(_NONREGRESSION_METRICS):
            raise _fail('nonregression_kind_missing:recipe:' + member)

    evaluated = evaluate_nonregression_series(
        validated_series,
        hac_level=hac_level_val,
        min_upper_bound=min_upper_val,
        min_paired_days=min_days_val,
        recipe_bh_q=bh_q_val,
        recipe_net_excess_insufficient=insuff_policy_val,
    )
    if evaluated['insufficient_days']:
        first = evaluated['insufficient_days'][0]
        raise _fail(f"nonregression_insufficient_days:{first['label']}:n={first['n']}<{min_days_val}")

    recipe_members = [m for m in roster_list if m in recipe_by_member]
    members_without_recipe = [m for m in roster_list if m not in recipe_by_member]
    return {
        'schema_version': NONREGRESSION_SCHEMA,
        'kind': NONREGRESSION_KIND,
        'path': nonregression_path(cohort_id),
        'sha256': actual_sha,
        'cohort_id': cohort_id,
        'lifecycle_receipt_sha256': bundle_sha256,
        'hac_level': hac_level_val,
        'min_upper_bound': min_upper_val,
        'min_paired_days': min_days_val,
        'recipe_bh_q': bh_q_val,
        'recipe_net_excess_insufficient': insuff_policy_val,
        'metrics': evaluated['metrics'],
        'recipe_members': recipe_members,
        'members_without_recipe': members_without_recipe,
        'recipe_status': 'exempt_no_prior_oof' if not recipe_members else 'compared',
        'would_block_cutover': evaluated['would_block_cutover'],
        'blocking': evaluated['blocking'],
        'undetermined': evaluated['undetermined'],
        'raw_upper_below_zero': evaluated['raw_upper_below_zero'],
        'bh': evaluated['bh'],
        'receipt_text': text,
    }


def check_packet_nonregression(packet, *, nonregression_thresholds=None, live_serving_models=None) -> None:
    """validate_packet: forward activation re-verifies the stored nonregression series and provenance."""
    record = packet.get('nonregression')
    baseline, ensemble = packet['baseline_pointer'], packet['ensemble']
    if baseline['cohort_id'] == ensemble['cohort_id']:
        if record is not None:
            raise _fail('packet_nonregression_invalid')
        return
    if not isinstance(record, dict) or not isinstance(record.get('receipt_text'), str):
        raise _fail('packet_nonregression_invalid')
    prov = record.get('provenance')
    if not isinstance(prov, dict) or not isinstance(prov.get('provenance_text'), str):
        raise _fail('packet_nonregression_invalid')
    (hac_level, min_upper, min_paired_days,
     recipe_bh_q, recipe_net_excess_insufficient) = _parse_nonregression_thresholds(nonregression_thresholds)
    bundle_sha = packet['approval']['approved_r33_cutover']['candidate_bundle']['sha256']
    recomputed = check_nonregression_receipt(
        record['receipt_text'].encode('utf-8'),
        expected_sha256=record.get('sha256'),
        cohort_id=ensemble['cohort_id'],
        bundle_sha256=bundle_sha,
        roster=ensemble['model_order'],
        hac_level=hac_level,
        min_upper=min_upper,
        min_paired_days=min_paired_days,
        recipe_bh_q=recipe_bh_q,
        recipe_net_excess_insufficient=recipe_net_excess_insufficient,
    )
    expected_serving = live_serving_models if live_serving_models is not None else prov.get('serving_models')
    prior = packet['approval'].get('prior_runtime_approval') or {}
    prior_cutover = prior.get('approved_r33_cutover') if isinstance(prior, dict) else None
    if isinstance(prior_cutover, dict) and isinstance(prior_cutover.get('artifacts'), dict) and prior_cutover['artifacts']:
        prior_serving = _normalize_serving_models(
            list(prior_cutover['artifacts'].keys()),
            reason='packet_nonregression_invalid',
        )
        if _normalize_serving_models(expected_serving, reason='packet_nonregression_invalid') != prior_serving:
            raise _fail('nonregression_provenance_serving_models_mismatch')
    recomputed_prov = check_nonregression_provenance(
        prov['provenance_text'].encode('utf-8'),
        series_sha256=recomputed['sha256'],
        cohort_id=ensemble['cohort_id'],
        prev_cohort_id=baseline['cohort_id'],
        serving_models=expected_serving,
    )
    recomputed['provenance'] = recomputed_prov
    if recomputed != record or recomputed['would_block_cutover'] is not False:
        raise _fail('packet_nonregression_invalid')


def check_serving_sanity(sanity, *, serving_table, trading_config):
    """B-1 fail-closed: the sanity of exactly this table, at the round trip serving will charge."""
    from services.r33_crossfit_serving import SANITY_SCHEMA
    from services.r33_ensemble import round_trip_cost
    if (not isinstance(sanity, dict) or sanity.get('schema_version') != SANITY_SCHEMA
            or sanity.get('serving_table_checksum') != serving_table.get('payload_checksum')
            or sanity.get('round_trip_cost') != round_trip_cost(trading_config['fees'])):
        raise _fail('serving_sanity_not_this_table_or_cost')
    if sanity.get('passed') is not True or sanity.get('reasons'):
        raise _fail('serving_curve_sanity_failed:' + ','.join(sanity.get('reasons') or ['unknown']))


RECALIBRATION_SCHEMA = 'r33-recalibration-approval-v1'
RECALIBRATION_FIELDS = frozenset({'schema_version', 'approved', 'scope', 'cohort_id', 'from_serving_table_checksum',
                                  'to_estimator', 'to_serving_table_checksum', 'approved_at', 'source_reference'})
# What a recalibration may change in the R33 object: its serving table and the ids derived from it.
RECALIBRATED_FIELDS = frozenset({'serving_calibration', 'artifact_id', 'payload_checksum'})


def _check_recalibration_approval(approval, *, cohort_id, from_table_checksum, to_table, now):
    """Wei's approval names this cohort, the live table, the new estimator and the exact new table."""
    from services.paired_nav_journal import _timestamp
    from services.r33_crossfit_serving import estimator_of
    if (not isinstance(approval, dict) or set(approval) != RECALIBRATION_FIELDS
            or approval['schema_version'] != RECALIBRATION_SCHEMA or approval['approved'] is not True
            or approval['scope'] != 'paper_r33_recalibration' or approval['cohort_id'] != cohort_id
            or not isinstance(from_table_checksum, str) or approval['from_serving_table_checksum'] != from_table_checksum
            or approval['to_estimator'] != estimator_of(to_table)
            or approval['to_serving_table_checksum'] != to_table.get('payload_checksum')
            or not isinstance(approval['source_reference'], str) or not approval['source_reference'].strip()
            or not isinstance(approval['approved_at'], str)):
        raise _fail('recalibration_approval_invalid')
    try:
        approved_at = _timestamp(approval['approved_at'])
    except ValueError as exc:
        raise _fail('recalibration_approval_invalid') from exc
    if approved_at > now:
        raise _fail('recalibration_approval_in_the_future')


def _prior_cutover_evidence(prior):
    """The R33 cutover evidence the live grant (or the grant it pins) carries: the live table's owner."""
    from services.r33_cutover import cutover_evidence
    evidence = cutover_evidence(prior, prior.get('admission')) if isinstance(prior, dict) else None
    if evidence is None:
        raise _fail('recalibration_prior_not_an_r33_cutover_grant')
    return evidence


def recalibration(*, pointer, ensemble, prior, merged_config, exit_rules, now, live_ensemble=None, approval=None):
    """A cutover inside the live cohort that only swaps the serving estimator (L3-EV-STEP).

    Same cohort, different R33 object = a recalibration: it needs Wei's approval naming the
    cohort, the live serving table, the new estimator and the exact new table. The live object
    must be the one the pointer and the live grant name, and the new object must equal it except
    for the serving table (same sealed bundle, artifacts, source calibration, roster, validation);
    the exit rules stay as they are. Anything else fails closed. A new cohort, or the same object
    again, is an ordinary cutover and must not carry a recalibration approval.
    Returns the packet record, or None for an ordinary cutover."""
    from services.r33_crossfit_serving import estimator_of
    from services.r33_ensemble import validate_ensemble
    same_cohort = pointer.get('cohort_id') == ensemble['cohort_id']
    if not same_cohort or pointer.get('payload_checksum') == ensemble['payload_checksum']:
        if approval is not None:
            raise _fail('recalibration_approval_without_a_recalibration')
        return None
    if approval is None:
        raise _fail('same_cohort_recalibration_requires_wei_approval')
    if not isinstance(live_ensemble, dict) or any(live_ensemble.get(k) != pointer.get(k) for k in IDENTITY_KEYS):
        raise _fail('recalibration_live_object_not_the_pointer')
    try:
        validate_ensemble(live_ensemble)
    except ValueError as exc:
        raise _fail('recalibration_live_object_invalid:' + str(exc)) from exc
    granted = _prior_cutover_evidence(prior)
    live_table, table = live_ensemble['serving_calibration'], ensemble['serving_calibration']
    if (granted['ensemble'] != {'artifact_id': live_ensemble['artifact_id'],
                                'payload_checksum': live_ensemble['payload_checksum']}
            or granted['calibration']['serving_table_checksum'] != live_table['payload_checksum']):
        raise _fail('recalibration_live_object_not_the_granted_object')
    if (set(live_ensemble) != set(ensemble)
            or any(live_ensemble[k] != ensemble[k] for k in set(ensemble) - RECALIBRATED_FIELDS)
            or (live_table.get('inputs') or {}).get('source_calibration_checksum')
            != (table.get('inputs') or {}).get('source_calibration_checksum')
            or estimator_of(live_table) == estimator_of(table)):
        raise _fail('recalibration_changes_more_than_the_estimator')
    if any((merged_config.get('exit') or {}).get(k) != exit_rules.get(k) for k in EXIT_FIELDS):
        raise _fail('recalibration_changes_the_exit_rules')
    _check_recalibration_approval(approval, cohort_id=ensemble['cohort_id'],
                                  from_table_checksum=live_table['payload_checksum'], to_table=table, now=now)
    return {'approval': deepcopy(approval),
            'from': {'artifact_id': live_ensemble['artifact_id'], 'payload_checksum': live_ensemble['payload_checksum'],
                     'serving_table_checksum': live_table['payload_checksum'], 'estimator': estimator_of(live_table)},
            'to': {'artifact_id': ensemble['artifact_id'], 'payload_checksum': ensemble['payload_checksum'],
                   'serving_table_checksum': table['payload_checksum'], 'estimator': estimator_of(table)}}


def check_packet_recalibration(packet, *, now) -> None:
    """validate_packet: the recalibration record is re-checked as prepare checked it, against the
    packet's live baseline, the prior grant it replaces and the new object."""
    record = packet.get('recalibration')
    baseline, ensemble = packet['baseline_pointer'], packet['ensemble']
    if record is None:
        if baseline['cohort_id'] == ensemble['cohort_id'] and baseline['payload_checksum'] != ensemble['payload_checksum']:
            raise _fail('same_cohort_recalibration_requires_wei_approval')
        return
    from services.r33_crossfit_serving import estimator_of
    approval, table = packet['approval'], ensemble['serving_calibration']
    prior = approval['prior_runtime_approval']
    granted = _prior_cutover_evidence(prior)
    source = record.get('from') if isinstance(record, dict) else None
    expected_to = {'artifact_id': ensemble['artifact_id'], 'payload_checksum': ensemble['payload_checksum'],
                   'serving_table_checksum': table['payload_checksum'], 'estimator': estimator_of(table)}
    before_exit = prior['configuration']['trading_config'].get('exit') or {}
    after_exit = approval['configuration']['trading_config'].get('exit') or {}
    # The new object is the granted one except for its serving table: same sealed bundle, artifacts,
    # source calibration and feature schema (prepare compared the objects themselves).
    evidence = approval['approved_r33_cutover']
    same_source = all(granted.get(k) == evidence.get(k)
                      for k in ('candidate_bundle', 'artifacts', 'base_artifact_set_checksum', 'feature_schema'))
    same_source = (same_source and granted['calibration'].get('source_payload_checksum')
                   == evidence['calibration'].get('source_payload_checksum')
                   and baseline['base_artifact_set_checksum'] == ensemble['base_artifact_set_checksum'])
    if (not same_source or not isinstance(record, dict) or set(record) != {'approval', 'from', 'to'}
            or not isinstance(source, dict)
            or set(source) != set(expected_to) or baseline['cohort_id'] != ensemble['cohort_id']
            or source['artifact_id'] != baseline['artifact_id']
            or source['payload_checksum'] != baseline['payload_checksum']
            or granted['ensemble'] != {k: source[k] for k in ('artifact_id', 'payload_checksum')}
            or granted['calibration']['serving_table_checksum'] != source['serving_table_checksum']
            or source['estimator'] == expected_to['estimator'] or record['to'] != expected_to
            or any(before_exit.get(k) != after_exit.get(k) for k in EXIT_FIELDS)):
        raise _fail('packet_recalibration_invalid')
    _check_recalibration_approval(record['approval'], cohort_id=ensemble['cohort_id'],
                                  from_table_checksum=granted['calibration']['serving_table_checksum'],
                                  to_table=table, now=now)


def check_prior(prior, *, live_prior, merged_config, admission, pointer):
    """The grant the cutover replaces must be the one KV serves now, for the config and pointer now."""
    if digest(prior) != digest(live_prior):
        raise _fail('prior_not_active_grant')
    if prior.get('admission') != admission:
        raise _fail('prior_not_active_admission')
    if digest(prior['configuration']['trading_config']) != digest(merged_config):
        raise _fail('prior_config_not_live_config')
    candidate = admission['strategy_bundle']['candidate_l3_identity']
    if any(candidate.get(k) != pointer.get(k) for k in IDENTITY_KEYS):
        raise _fail('prior_candidate_not_live_pointer')


def _int(value, low, high):
    return type(value) is int and low <= value <= high


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def validate_loss_guard(policy):
    """The Worker's P5 window check (riskChecks/p5Losses.ts evaluateBoundedLosses), field for field.

    The kv-config step writes KV directly (no Worker admin validation) and riskChain throws on a bad
    window, so the controller refuses it first. Exactly the Worker's seven fields.
    """
    if (not isinstance(policy, dict) or set(policy) != set(LOSS_GUARD_FIELDS)
            or not _int(policy['lookbackSessions'], 1, 60)
            or not _int(policy['releaseAfterSessions'], 1, policy['lookbackSessions'])
            or not _int(policy['minimumClosedTrades'], 3, 100)
            or not _int(policy['maximumClosedTrades'], policy['minimumClosedTrades'], 100)
            or not _number(policy['scale']) or not 0 < policy['scale'] <= 1
            or not _number(policy['minimumLossValue']) or policy['minimumLossValue'] < 0
            or policy['channel'] not in ('stopouts', 'net_pnl')):
        raise _fail('loss_guard_invalid')
    return policy


def check_config_changes(changes):
    """An r33-cutover-config-changes-v1 file's own shape: schema, CONFIG_CHANGE_PATHS paths and the lossGuard window."""
    from services.r33_cutover import CONFIG_CHANGE_PATHS
    if (not isinstance(changes, dict) or changes.get('schema_version') != CONFIG_CHANGES_SCHEMA
            or set(changes) != {'schema_version', 'card', 'source_reference', 'remove', 'set'}
            or not isinstance(changes['source_reference'], str) or not changes['source_reference'].strip()
            or not isinstance(changes['remove'], list) or not isinstance(changes['set'], dict)):
        raise _fail('config_changes_schema')
    paths = [*changes['remove'], *changes['set']]
    if (not paths or not all(isinstance(path, str) for path in paths) or len(set(paths)) != len(paths)
            or not set(paths) <= set(CONFIG_CHANGE_PATHS)):
        raise _fail('config_changes_paths')
    for path, value in changes['set'].items():
        if value is None:
            raise _fail('config_changes_set_null:' + path)
        if path == LOSS_GUARD_PATH:
            validate_loss_guard(value)
    return changes


def config_changes_state(merged, changes):
    """'applied' when every operation is already live in merged (each removed path absent, each set value
    equal), 'pending' when none is, 'partial' otherwise. A file with a bad shape raises (check_config_changes)."""
    from services.r33_cutover import _ABSENT, _get
    check_config_changes(changes)
    live = [_get(merged, path) is _ABSENT for path in changes['remove']]
    live += [_get(merged, path) == value for path, value in changes['set'].items()]
    return 'applied' if all(live) else 'pending' if not any(live) else 'partial'


def apply_config_changes(merged, changes):
    """The merged config with one reviewed CONFIG_CHANGE_PATHS change: removals, then values.

    Each path must really change (a removal of an absent path or a value already live is refused),
    so a changes file can ride exactly one cutover.
    """
    from services.r33_cutover import _ABSENT, _get, _set
    check_config_changes(changes)
    result = deepcopy(merged)
    for path in changes['remove']:
        if _get(result, path) is _ABSENT:
            raise _fail('config_changes_remove_absent:' + path)
        _set(result, path, _ABSENT)
    for path, value in changes['set'].items():
        if _get(result, path) == value:
            raise _fail('config_changes_set_unchanged:' + path)
        _set(result, path, value)
    return result


def next_raw_config(raw, next_merged):
    """Raw KV with only the scope paths set to their next merged values; Worker merging does the rest.

    The policy block has no Worker default, so the raw block must already be the whole merged one.
    A CONFIG_CHANGE_PATHS path may be absent: the Worker merges it only when trading:config stores it.
    """
    from services.r33_cutover import CONFIG_CHANGE_PATHS, SCOPE_PATHS, _ABSENT, _get, _set, changed_paths
    if raw.get('l4Distribution') is None:
        raise _fail('raw_policy_missing')
    result = deepcopy(raw)
    for path in SCOPE_PATHS:
        value = _get(next_merged, path)
        if value is _ABSENT and path not in CONFIG_CHANGE_PATHS:
            raise _fail('next_config_missing:' + path)
        if _get(result, path) != value:
            _set(result, path, value)
    changed_paths(raw, result)
    return result


def prepare(*, raw_config, merged_config, prior, old_admission, pointer, current_plan_id, bundle, bundle_path,
            bundle_sha256, serving_table, training_label_known_max, source_evidence, exit_rules, business_date,
            effective_signal_date, wei_approval, source_reference, approved_at, runtime_key, runtime_before,
            archive_uri, serving_sanity, oof_checks_report, now, live_ensemble=None, recalibration_approval=None,
            config_changes=None, nonregression_receipt=None, nonregression_sha256=None,
            nonregression_thresholds=None, nonregression_provenance=None, live_serving_models=None,
            probability_table=None, rollback=False):
    """Every value the five steps write, validated with the same owners serving uses.

    serving_sanity is r33_crossfit_serving.serving_curve_sanity of this serving table at the
    granted round trip (B-1); a failed or foreign result fails closed. oof_checks_report is the
    sealed receipt check_oof_checks_report verified against the bundle checksum. live_ensemble is
    the object the live pointer names and recalibration_approval Wei's approval of a same-cohort
    estimator swap (see recalibration); without it a same-cohort swap fails closed. config_changes is a
    reviewed r33-cutover-config-changes-v1 change of CONFIG_CHANGE_PATHS (apply_config_changes)."""
    from services.active8_paper_admission import (KEY, RUNTIME_SCHEMA, SCHEMA as ADMISSION_SCHEMA,
                                                  validate_admission, validate_runtime_approval)
    from services.l3_equal_weight_bundle import build_bundle
    from services.l4_distribution_lifecycle import ACCEPTANCE_CHECKS
    from services.l4_distribution import digest as packet_digest
    from services.l4_distribution_runtime import distribution_policy_identity, validate_opb_policy
    from services.l4_release_packet import prepare_packet
    from services.paper_strategy_mode import validate_model_mode
    from services.paired_nav_strategy_bundle import SCHEMA as BUNDLE_SCHEMA
    from services.r33_cutover import SCHEMA as EVIDENCE_SCHEMA, RANK_POOL_SCHEMA, changed_paths, validate_against_ensemble
    from services.r33_crossfit_serving import estimator_of, table_name
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX
    from services.strategy_ab import FEE_TERMS, R33_SCHEMA, bind_r33
    if set(exit_rules) != set(EXIT_FIELDS):
        raise _fail('exit_rules_required')
    ensemble = ensemble_from_bundle(bundle, bundle_path=bundle_path, bundle_sha256=bundle_sha256,
                                    serving_table=serving_table)
    recalibrated = recalibration(pointer=pointer, ensemble=ensemble, prior=prior, merged_config=merged_config,
                                 exit_rules=exit_rules, now=now, live_ensemble=live_ensemble,
                                 approval=recalibration_approval)
    new_cohort = pointer.get('cohort_id') != ensemble['cohort_id']
    if rollback:
        if pointer.get('payload_checksum') == ensemble['payload_checksum']:
            raise _fail('rollback_target_already_live')
        if config_changes is not None:
            raise _fail('rollback_forbids_config_changes')
        if (nonregression_receipt is not None or nonregression_sha256 is not None
                or nonregression_provenance is not None):
            raise _fail('rollback_forbids_nonregression_receipt')
        nonregression = None
    elif new_cohort:
        (hac_level, min_upper, min_paired_days,
         recipe_bh_q, recipe_net_excess_insufficient) = _parse_nonregression_thresholds(nonregression_thresholds)
        nonregression = check_nonregression_receipt(
            nonregression_receipt,
            expected_sha256=nonregression_sha256,
            cohort_id=ensemble['cohort_id'],
            bundle_sha256=bundle_sha256,
            roster=ensemble['model_order'],
            hac_level=hac_level,
            min_upper=min_upper,
            min_paired_days=min_paired_days,
            recipe_bh_q=recipe_bh_q,
            recipe_net_excess_insufficient=recipe_net_excess_insufficient,
        )
        prior_cutover = prior.get('approved_r33_cutover') if isinstance(prior, dict) else None
        if (isinstance(prior_cutover, dict) and isinstance(prior_cutover.get('artifacts'), dict)
                and prior_cutover['artifacts']):
            prior_serving = _normalize_serving_models(
                list(prior_cutover['artifacts'].keys()),
                reason='nonregression_serving_models_invalid',
            )
            if _normalize_serving_models(live_serving_models, reason='nonregression_serving_models_invalid') != prior_serving:
                raise _fail('nonregression_provenance_serving_models_mismatch')
        prov_record = check_nonregression_provenance(
            nonregression_provenance,
            series_sha256=nonregression['sha256'],
            cohort_id=ensemble['cohort_id'],
            prev_cohort_id=pointer.get('cohort_id'),
            serving_models=live_serving_models,
        )
        nonregression['provenance'] = prov_record
        if nonregression['would_block_cutover']:
            raise _fail('nonregression_would_block_cutover:' + ','.join(nonregression['blocking']))
    else:
        if (nonregression_receipt is not None or nonregression_sha256 is not None
                or nonregression_provenance is not None):
            raise _fail('nonregression_receipt_without_a_new_cohort')
        nonregression = None
    oof_checks = oof_checks_receipt(oof_checks_report, checksum=bundle['oof_checks']['checksum'])
    check_serving_sanity(serving_sanity, serving_table=serving_table, trading_config=merged_config)
    identity = l3_identity(ensemble)
    candidate = build_bundle(l3_identity=identity, ensemble=ensemble,
                             training_label_known_max=training_label_known_max)
    policy = merged_config['l4Distribution']
    opb = {k: v for k, v in policy['opb'].items() if k != 'approved_policy_identity'}
    shape = {'policy_schema': policy['policy_schema']} if policy.get('policy_schema') is not None else {}
    opb['approved_policy_identity'] = distribution_policy_identity(
        {**shape, 'artifact': candidate, 'constraints': policy['constraints'], 'opb': opb}, identity)
    source = {**deepcopy(source_evidence), 'scope': 'native_engineering_paper_execution', 'complete': True,
              'model_checksum': candidate['model_checksum'], 'efficacy_status': 'unproven',
              # The OPB starts over: the prior policy's rewards and replay do not transfer.
              'opb_prior_rewards_transferred': False, 'opb_policy': opb}
    acceptance = {'schema_version': 'l4-paper-acceptance-v1', 'model_checksum': candidate['model_checksum'],
                  'l3_identity_checksum': packet_digest(identity), 'feature_schema': candidate['feature_schema'],
                  'checks': dict.fromkeys(ACCEPTANCE_CHECKS, True), 'source_evidence_checksum': packet_digest(source),
                  'acceptance_mode': 'paper_experiment', 'efficacy_status': 'unproven',
                  'experiment_authorization': {'scope': 'paper', 'approved': True, 'source_reference': source_reference,
                                               'model_checksum': candidate['model_checksum']}}
    # prepare_packet releases the L4 bundle and checks constraints and OPB; the cutover then
    # changes only the scope paths of the live policy, so its other fields stay as they are.
    packet = prepare_packet(current_config=merged_config, candidate=candidate, acceptance=acceptance,
                            source_evidence=source, l3_identity=identity, constraints=policy['constraints'],
                            signal_date=business_date, current_l3_identity=l3_identity(pointer),
                            current_plan_id=current_plan_id)
    released = packet['next_config']['l4Distribution']
    next_policy = deepcopy(policy)
    next_policy.update(artifact=deepcopy(released['artifact']), operating_mode=released['operating_mode'],
                       strategy_role=released['strategy_role'])
    next_policy['opb']['approved_policy_identity'] = distribution_policy_identity(next_policy, identity)
    validate_model_mode(next_policy)
    validate_opb_policy(next_policy, next_policy['opb']['approved_policy_identity'], business_date)
    next_merged = deepcopy(merged_config)
    next_merged['l4Distribution'] = next_policy
    next_merged['exit'] = {**next_merged.get('exit', {}), **exit_rules}
    if config_changes is not None:
        next_merged = apply_config_changes(next_merged, config_changes)
    if digest(raw_config.get('l4Distribution')) != digest(policy):
        raise _fail('merged_policy_not_raw')
    next_raw = next_raw_config(raw_config, next_merged)

    check_prior(prior, live_prior=prior, merged_config=merged_config, admission=old_admission, pointer=pointer)
    configuration = deepcopy(prior['configuration'])
    configuration['trading_config'] = deepcopy(next_merged)
    strategy = {'schema_version': BUNDLE_SCHEMA, 'comparison_unit': 'complete_l3_l4_strategy',
                'declared_signal_date': business_date, 'baseline_l3_identity': l3_identity(pointer),
                'candidate_l3_identity': identity, 'baseline_trading_config': deepcopy(merged_config),
                'candidate_trading_config': deepcopy(next_merged),
                'source_evidence_checksum': packet['source_evidence_checksum'], 'production_effect': False}
    strategy['bundle_checksum'] = digest(strategy)
    experiment_id = digest({'schema_version': R33_SCHEMA, 'B': strategy['bundle_checksum'], 'fee_terms': FEE_TERMS})
    strategy = bind_r33(strategy, experiment_id=experiment_id, ensemble=ensemble)
    admission = {'schema_version': ADMISSION_SCHEMA, 'scope': 'paper', 'approved': True,
                 'efficacy_status': 'unproven', 'nav_gate_role': 'performance_review_after_paper_admission',
                 'source_reference': source_reference, 'approved_at': approved_at, 'business_date': business_date,
                 'strategy_bundle': strategy, 'configuration': deepcopy(configuration)}
    admission['admission_checksum'] = digest(admission)
    evidence = {'schema_version': EVIDENCE_SCHEMA, 'mode': next_merged['l4Distribution']['operating_mode'],
                'candidate_bundle': {'path': bundle_path, 'sha256': bundle_sha256, 'cohort_id': ensemble['cohort_id'],
                                     'manifest_checksum': bundle['manifest_checksum'],
                                     'oof_checks_checksum': bundle['oof_checks']['checksum'],
                                     'oof_checks_status': 'pass', 'pit_certified': True},
                'artifacts': deepcopy(ensemble['base_artifacts']),
                'base_artifact_set_checksum': ensemble['base_artifact_set_checksum'],
                'ensemble': {'artifact_id': ensemble['artifact_id'], 'payload_checksum': ensemble['payload_checksum']},
                'calibration': {'source_payload_checksum': bundle['calibration']['payload_checksum'],
                                'serving_table_path': f"{BUNDLE_PREFIX}/{ensemble['cohort_id']}/"
                                                      f"{table_name(estimator_of(serving_table))}",
                                'serving_table_checksum': serving_table['payload_checksum']},
                'rank_pool_schema': RANK_POOL_SCHEMA, 'feature_schema': candidate['feature_schema'],
                'l4_model_checksum': candidate['model_checksum'],
                'economics_change_scope': changed_paths(merged_config, next_merged),
                'first_night': {'supersedes_plan_policy_identity': policy['opb']['approved_policy_identity'],
                                'effective_signal_date': effective_signal_date},
                'wei_approval': deepcopy(wei_approval)}
    approval = {'schema_version': RUNTIME_SCHEMA, 'admission': deepcopy(admission),
                'configuration': deepcopy(configuration), 'scope': 'paper', 'approved': True,
                'approved_at': approved_at, 'maturity_transfer': False, 'efficacy_status': 'unproven',
                'source_reference': source_reference, 'prior_runtime_approval': deepcopy(prior),
                'approved_r33_cutover': evidence}
    approval['approval_checksum'] = digest(approval)
    validate_admission(admission, artifact=ensemble, now=now)
    validate_runtime_approval(approval, admission, now=now)
    validate_against_ensemble(evidence, ensemble)
    row = ensemble_row(ensemble, bundle, archive_uri=archive_uri)
    result = {'schema_version': SCHEMA, 'ensemble': ensemble, 'ensemble_row': row, 'serving_table': serving_table,
              'l4_packet': packet, 'admission': admission, 'approval': approval,
              'baseline_pointer': {k: pointer[k] for k in IDENTITY_KEYS},
              'writes': {'kv-config': {'key': 'trading:config', 'before': raw_config, 'after': next_raw},
                         'admission': {'key': KEY, 'before': old_admission, 'after': admission},
                         'grant': {'key': runtime_key, 'before': runtime_before, 'after': approval}},
              'roster': {'model_order': list(ensemble['model_order']), 'source': 'sealed_bundle_serving_table'},
              'serving_sanity': deepcopy(serving_sanity),
              'oof_checks': oof_checks,
              'recalibration': recalibrated,
              'nonregression': nonregression,
              'config_changes': deepcopy(config_changes),
              'e7_followup': 'trading:config is manifest-managed (E-7): upload the new raw value to GCS and '
                             'update the manifest digest by PR after the kv-config step; the drift alert is expected.',
              # NEW-L01#SliceA (Wei 10/28 Q40): accepted consequence, listed so nobody repairs it.
              'expected_after_cutover': ['l4_opb_arm_replay returns not_applicable:l3_identity_changed for every '
                                         'pre-cutover plan; the OPB replay ledger restarts from the first R33 plan.']}
    if rollback:
        result['rollback'] = True
    if probability_table is not None:
        result['probability_table'] = deepcopy(probability_table)
        check_packet_probability_table(result)
    return seal(result)


def check_packet_probability_table(packet):
    """When packet carries probability_table.payload, verify it binds to the packet's ensemble and serving table.

    round_trip_cost is intentionally not compared against the live cost owner here (rollback/resume may run
    after the owner changes); serving's bind_to_ensemble re-checks the live cost owner every day.
    """
    entry = packet.get('probability_table')
    if entry is None:
        return
    if not isinstance(entry, dict):
        raise _fail('probability_table_not_bound')
    if 'payload' not in entry:
        if isinstance(entry.get('error'), str) and entry['error']:
            return
        raise _fail('probability_table_not_bound')
    from services.r33_probability_table import table_path_for, validate_probability_table
    payload = entry['payload']
    ensemble = packet['ensemble']
    serving_table = packet['serving_table']
    try:
        validate_probability_table(payload)
        expected_path = table_path_for(
            (ensemble.get('source_bundle') or {}).get('path'),
            serving_table.get('payload_checksum'),
        )
    except Exception as exc:
        raise _fail('probability_table_not_bound') from exc
    calibration = ensemble.get('serving_calibration') or {}
    if (payload['serving_table_checksum'] != serving_table.get('payload_checksum')
            or payload['model_order'] != list(ensemble.get('model_order') or ())
            or payload['variant'] != ensemble.get('variant')
            or payload['horizon_sessions'] != calibration.get('horizon_sessions')
            or entry.get('path') != expected_path):
        raise _fail('probability_table_not_bound')


def prepare_reverse_cutover(*, raw_config, merged_config, prior, old_admission, pointer, current_plan_id, bundle,
                            bundle_path, bundle_sha256, serving_table, training_label_known_max, source_evidence,
                            exit_rules, business_date, effective_signal_date, wei_approval, source_reference,
                            approved_at, runtime_key, runtime_before, archive_uri, serving_sanity, oof_checks_report,
                            now, live_ensemble=None, recalibration_approval=None):
    """Prepare a 5-step reverse cutover packet targeting the prior R33 object (same validators, rollback=True)."""
    return prepare(
        raw_config=raw_config, merged_config=merged_config, prior=prior, old_admission=old_admission, pointer=pointer,
        current_plan_id=current_plan_id, bundle=bundle, bundle_path=bundle_path, bundle_sha256=bundle_sha256,
        serving_table=serving_table, training_label_known_max=training_label_known_max,
        source_evidence=source_evidence, exit_rules=exit_rules, business_date=business_date,
        effective_signal_date=effective_signal_date, wei_approval=wei_approval, source_reference=source_reference,
        approved_at=approved_at, runtime_key=runtime_key, runtime_before=runtime_before, archive_uri=archive_uri,
        serving_sanity=serving_sanity, oof_checks_report=oof_checks_report, now=now, live_ensemble=live_ensemble,
        recalibration_approval=recalibration_approval, config_changes=None, nonregression_receipt=None,
        nonregression_sha256=None, nonregression_provenance=None, rollback=True,
    )


def seal(packet):
    """Checksum over every packet field (the deployed controller source included)."""
    packet['packet_checksum'] = digest({k: v for k, v in packet.items() if k != 'packet_checksum'})
    return packet


def validate_packet(packet, *, now, rollback=False, nonregression_thresholds=None):
    """At every activation: the seal, and the same owners prepare ran, on the values about to be written.

    The seal is an unkeyed digest, so it only catches accidents; re-validating means an edited
    packet still cannot write anything the validators would not have accepted.
    """
    from services.active8_paper_admission import KEY, validate_admission, validate_runtime_approval
    from services.paired_nav_l3_candidate import _validate_r33_row
    from services.r33_cutover import _ABSENT, _get, changed_paths, validate_against_ensemble
    if digest({k: v for k, v in packet.items() if k != 'packet_checksum'}) != packet.get('packet_checksum'):
        raise _fail('packet_checksum_mismatch')
    writes, admission, approval = packet['writes'], packet['admission'], packet['approval']
    ensemble, evidence = packet['ensemble'], approval['approved_r33_cutover']
    if (writes['kv-config']['key'] != 'trading:config' or writes['admission']['key'] != KEY
            or writes['admission']['after'] != admission or writes['grant']['after'] != approval
            or writes['admission']['before'] != approval['prior_runtime_approval']['admission']):
        raise _fail('packet_writes_not_the_validated_values')
    # The Worker throws on a bad P5 window (riskChain), and the kv-config step bypasses its admin validation.
    loss_guard = _get(approval['configuration']['trading_config'], LOSS_GUARD_PATH)
    if loss_guard is not _ABSENT:
        validate_loss_guard(loss_guard)
    validate_admission(admission, artifact=ensemble, now=now)
    validate_runtime_approval(approval, admission, now=now)
    validate_against_ensemble(evidence, ensemble)
    _validate_r33_row(packet['ensemble_row'], ensemble)
    if packet['serving_table'] != ensemble['serving_calibration']:
        raise _fail('serving_table_not_the_ensemble_table')
    if not rollback:
        check_packet_probability_table(packet)
    check_serving_sanity(packet.get('serving_sanity'), serving_table=packet['serving_table'],
                         trading_config=approval['configuration']['trading_config'])
    check_packet_oof_checks(packet.get('oof_checks'), evidence=evidence, ensemble=ensemble)
    check_packet_recalibration(packet, now=now)
    if packet.get('rollback') is True and not rollback:
        raise _fail('rollback_packet_requires_rollback_mode')
    if not rollback:
        check_packet_nonregression(packet, nonregression_thresholds=nonregression_thresholds)
    before, after = writes['kv-config']['before'], writes['kv-config']['after']
    granted = approval['configuration']['trading_config']
    changed = changed_paths(before, after)
    if (sorted(changed) != sorted(evidence['economics_change_scope'])
            or any(_get(after, path) != _get(granted, path) for path in changed)):
        raise _fail('raw_config_not_the_granted_change')


def step_states(packet, observed):
    """done / pending / drift per step from the live values; done steps must form a prefix."""
    pointer = observed['pointer']
    candidate = {k: packet['ensemble_row'][k] for k in IDENTITY_KEYS}
    states = {}
    for name, write in packet['writes'].items():
        value = observed[write['key']]
        states[name] = ('done' if digest(value) == digest(write['after'])
                        else 'pending' if digest(value) == digest(write['before']) else 'drift')
    row = observed['r33_row']
    current = {k: (pointer or {}).get(k) for k in IDENTITY_KEYS}
    states['promotion'] = ('done' if current == candidate
                           else 'pending' if current == packet['baseline_pointer'] else 'drift')
    if packet.get('rollback') is True:
        row_matches = row is not None and all(row.get(k) == v for k, v in packet['ensemble_row'].items())
        row_state = row.get('state') if isinstance(row, dict) else None
        row_effect = row.get('production_effect') if isinstance(row, dict) else None
        if states['promotion'] == 'done':
            states['r33-row'] = 'done' if (row_matches and row_state == 'production' and row_effect == 1) else 'drift'
        elif row_matches and row_state == 'archived' and row_effect == 0:
            states['r33-row'] = 'done' if states['grant'] == 'done' else 'pending'
        else:
            states['r33-row'] = 'drift'
    else:
        states['r33-row'] = ('pending' if row is None
                             else 'done' if all(row.get(k) == v for k, v in packet['ensemble_row'].items()) else 'drift')
    order = [states[name] for name in STEPS]
    if 'drift' in order or order != sorted(order, key=lambda s: s != 'done'):
        raise _fail('live_state_drift:' + ','.join(f'{n}={states[n]}' for n in STEPS))
    return states


def next_step(packet, observed):
    states = step_states(packet, observed)
    return next((name for name in STEPS if states[name] == 'pending'), None), states


def valid_exit_rules(exit_rules):
    """trading:config.exit swing stop in (-1, 0) and holding limit an integer >= 1 (Worker swingExitConfigError)."""
    if not isinstance(exit_rules, dict) or set(exit_rules) != set(EXIT_FIELDS):
        return False
    stop, age = exit_rules['swingHardStopPct'], exit_rules['swingMaxHoldSessions']
    return type(stop) in (int, float) and -1 < stop < 0 and type(age) is int and age >= 1


def rollback_value(packet, step, exit_rules=None):
    """The value a rollback of `step` writes: its recorded `before`.

    The Worker requires trading:config.exit.swingHardStopPct / swingMaxHoldSessions in every
    operating mode (the swing exit's only owner). A kv-config `before` recorded while the pre-R33
    swing exit kept its stop and age in code has neither field, and restoring it verbatim would
    leave a config the Worker refuses to load. The operator then names both values explicitly
    (the pre-R33 ORL rules were -0.08 / 20) and they are written into the restored raw config;
    nothing here supplies them. A `before` that already carries both is restored exactly and
    refuses the inputs, so a recorded value is never overridden."""
    before = packet['writes'][step]['before'] if step in packet['writes'] else None
    if step != 'kv-config':
        if exit_rules is not None:
            raise _fail('rollback_exit_rules_only_for_kv_config')
        return before
    recorded = [k for k in EXIT_FIELDS if k in (before.get('exit') or {})]
    if len(recorded) == len(EXIT_FIELDS):
        if exit_rules is not None:
            raise _fail('rollback_exit_rules_already_recorded')
        return before
    if recorded:
        raise _fail('rollback_before_exit_rules_partial')
    if exit_rules is None:
        raise _fail('rollback_exit_rules_required')
    if not valid_exit_rules(exit_rules):
        raise _fail('rollback_exit_rules_invalid')
    restored = deepcopy(before)
    restored['exit'] = {**(before.get('exit') or {}), **exit_rules}
    return restored


def rollback_merged_config(prior_config, exit_rules):
    """The Worker-merged config a kv-config rollback must read back: the prior grant's, plus the
    explicitly restored exit rules when the recorded `before` lacked them."""
    if exit_rules is None:
        return prior_config
    expected = deepcopy(prior_config)
    expected['exit'] = {**(prior_config.get('exit') or {}), **exit_rules}
    return expected


def rollback_step(packet, observed):
    """The last done step; undoing it is its write reversed (promotion: the atomic publisher back to baseline)."""
    states = step_states(packet, observed)
    return next((name for name in reversed(STEPS) if states[name] == 'done'), None), states


def readback_eventually(
    predicate,
    *,
    window=READBACK_WINDOW_SECONDS,
    interval=READBACK_INTERVAL_SECONDS,
    clock=time.monotonic,
    sleep=time.sleep,
):
    """Poll `predicate()` until truthy or `window` seconds pass (Cloudflare KV ~60s edge cache).

    Shared post-write readback helper for `r33_switch` and `r33_auto_promotion` (SPEC §14.5).
    Use ONLY for post-write readback; pre-write precondition checks (`check_prior`) must read once
    and fail closed.
    """
    deadline = clock() + window
    while True:
        if predicate():
            return True
        if clock() >= deadline:
            return False
        remaining = deadline - clock()
        sleep(min(interval, remaining) if remaining > 0 else interval)


def kv_readback_eventually(
    key,
    expected,
    *,
    kv_read,
    window=READBACK_WINDOW_SECONDS,
    interval=READBACK_INTERVAL_SECONDS,
    clock=time.monotonic,
    sleep=time.sleep,
):
    """Return True once `kv_read(key)` matches `expected` by canonical digest within `window` seconds."""
    expected_digest = digest(expected)
    return readback_eventually(
        lambda: digest(kv_read(key)) == expected_digest,
        window=window,
        interval=interval,
        clock=clock,
        sleep=sleep,
    )


def _wait_merged_config(load_merged_config, expected, *, reason, window, interval, clock, sleep):
    expected_digest = digest(expected)
    if not readback_eventually(
        lambda: digest(load_merged_config()) == expected_digest,
        window=window,
        interval=interval,
        clock=clock,
        sleep=sleep,
    ):
        raise _fail(reason)


def _wait_active_approval(verify_active_approval, admission, expected_approval, *, reason, window, interval, clock, sleep):
    expected_digest = digest(expected_approval)

    def _matches():
        try:
            return digest(verify_active_approval(admission)) == expected_digest
        except RuntimeError:
            return False

    if not readback_eventually(_matches, window=window, interval=interval, clock=clock, sleep=sleep):
        raise _fail(reason)


def _wait_step_states(packet, predicate, *, kv_read, learning_query, window, interval, clock, sleep):
    captured: dict[str, str] = {}

    def _check():
        try:
            observed = _observe_live_state(packet, kv_read=kv_read, learning_query=learning_query)
            st = step_states(packet, observed)
        except RuntimeError:
            return False
        if predicate(st):
            captured.clear()
            captured.update(st)
            return True
        return False

    if not readback_eventually(_check, window=window, interval=interval, clock=clock, sleep=sleep):
        return None
    return captured


def _observe_live_state(packet, *, kv_read, learning_query):
    """Read live KV + learning D1 state for `step_states`."""
    observed = {w['key']: kv_read(w['key']) for w in packet['writes'].values()}
    rows = learning_query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
                          [packet['ensemble_row']['artifact_id']])
    observed['r33_row'] = rows[0] if rows else None
    pointers = learning_query('SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1', [])
    if len(pointers) != 1:
        raise _fail('ensemble_pointer_cardinality')
    observed['pointer'] = pointers[0]
    return observed


def promote_r33_reinstate(packet, *, learning_client, confirm=True, reason='r33_auto_promotion_rollback'):
    """Invoke the atomic publisher in `reinstate=True` mode for a reverse-cutover packet."""
    from services.model_artifact_registry import run_active8_ensemble_bundle_promotion_controller
    row = packet['ensemble_row']
    registry = learning_client.query(
        "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
        [row['training_run_id']],
    )
    pointers = learning_client.query('SELECT * FROM model_champion_pointers', [])
    result = run_active8_ensemble_bundle_promotion_controller(
        training_run_id=row['training_run_id'],
        registry_rows=registry,
        d1_pointers=pointers,
        ensemble_artifact_id=row['artifact_id'],
        ensemble_payload_checksum=row['payload_checksum'],
        evaluation_business_date=packet['admission']['business_date'],
        paper_admission=packet['admission'],
        confirm=confirm,
        reason=reason,
        reinstate=True,
    )
    result.pop('artifacts', None)
    if confirm and result.get('status') != 'ok':
        raise _fail('promotion_reinstate_not_committed:' + str(result.get('decision')))
    return result


def unwind_cutover_steps(
    packet,
    *,
    kv_read,
    kv_write,
    load_merged_config,
    learning_query,
    learning_execute=None,
    snapshot_config=None,
    restore_exit_rules=None,
    failed_step=None,
    readback_window=READBACK_WINDOW_SECONDS,
    readback_interval=READBACK_INTERVAL_SECONDS,
    clock=time.monotonic,
    sleep=time.sleep,
):
    """Undo already-written cutover steps in exact reverse order (r33-row -> grant -> admission -> kv-config).

    Never deletes an archived historical row on a rollback packet (`packet['rollback'] is True`),
    and refuses to unwind once `promotion` has committed (pointer already moved).
    When `failed_step` is provided, that step is unconditionally treated as possibly written
    (KV PUT may have succeeded before a readback timeout while edge caches still serve the old
    value): it writes back `before` and waits for readback confirmation, returning `unwound=False`
    if readback does not confirm.
    Returns `{'status': 'rolled_back'|'rollback_failed', ...}`.
    """
    is_reverse_packet = packet.get('rollback') is True
    steps_unwound: list[str] = []
    try:
        observed = _observe_live_state(packet, kv_read=kv_read, learning_query=learning_query)
    except Exception as exc:
        return {
            'status': 'rollback_failed', 'unwound': False, 'steps_unwound': steps_unwound,
            'unwind_failed_step': 'observe', 'unwind_error': str(exc), 'step_states': None,
        }
    candidate = {k: packet['ensemble_row'][k] for k in IDENTITY_KEYS}
    current = {k: (observed['pointer'] or {}).get(k) for k in IDENTITY_KEYS}
    if current == candidate:
        return {
            'status': 'rollback_failed', 'unwound': False, 'steps_unwound': steps_unwound,
            'unwind_failed_step': 'promotion', 'unwind_error': 'r33_switch:cannot_unwind_committed_promotion',
            'step_states': None,
        }

    for step in ('r33-row', 'grant', 'admission', 'kv-config'):
        try:
            if step == 'r33-row':
                if is_reverse_packet:
                    continue
                if observed['r33_row'] is not None or step == failed_step:
                    if learning_execute is None:
                        raise _fail('learning_execute_required_for_candidate_unwind')
                    learning_execute(
                        "DELETE FROM active8_ensemble_artifacts_v1 WHERE artifact_id=? AND state='candidate' "
                        "AND production_effect=0",
                        [packet['ensemble_row']['artifact_id']],
                    )
                    after_rows = learning_query(
                        'SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
                        [packet['ensemble_row']['artifact_id']],
                    )
                    if after_rows:
                        raise _fail('r33_row_not_removed')
                    steps_unwound.append('r33-row')
                continue

            write = packet['writes'][step]
            live_val = kv_read(write['key'])
            live_digest = digest(live_val)
            before_digest = digest(write['before'])
            after_digest = digest(write['after'])
            force_restore = (step == failed_step)
            if not force_restore and live_digest == before_digest:
                continue
            if live_digest not in (before_digest, after_digest):
                raise _fail('live_value_changed_before_unwind:' + write['key'])
            restored = rollback_value(packet, step, restore_exit_rules if step == 'kv-config' else None)
            if step == 'kv-config' and snapshot_config is not None:
                snapshot_config(write['after'], restored, 'r33_cutover_unwind_' + packet['packet_checksum'][:16])
            kv_write(write['key'], restored)
            if not kv_readback_eventually(
                write['key'], restored, kv_read=kv_read,
                window=readback_window, interval=readback_interval, clock=clock, sleep=sleep,
            ):
                raise _fail('unwind_kv_readback_timeout:' + write['key'])
            if step == 'kv-config':
                prior_cfg = packet['approval']['prior_runtime_approval']['configuration']['trading_config']
                expected_merged = rollback_merged_config(prior_cfg, restore_exit_rules)
                _wait_merged_config(
                    load_merged_config,
                    expected_merged,
                    reason='worker_merged_config_not_the_prior_config',
                    window=readback_window,
                    interval=readback_interval,
                    clock=clock,
                    sleep=sleep,
                )
            steps_unwound.append(step)
        except Exception as exc:
            return {
                'status': 'rollback_failed', 'unwound': False, 'steps_unwound': steps_unwound,
                'unwind_failed_step': step, 'unwind_error': str(exc), 'step_states': None,
            }

    post_states = _wait_step_states(
        packet,
        lambda st: all(v == 'pending' for v in st.values()),
        kv_read=kv_read,
        learning_query=learning_query,
        window=readback_window,
        interval=readback_interval,
        clock=clock,
        sleep=sleep,
    )
    if post_states is None:
        return {
            'status': 'rollback_failed', 'unwound': False, 'steps_unwound': steps_unwound,
            'unwind_failed_step': 'verify_post_unwind',
            'unwind_error': 'r33_switch:post_unwind_state_not_pending',
            'step_states': None,
        }
    return {
        'status': 'rolled_back', 'unwound': True, 'steps_unwound': steps_unwound,
        'unwind_failed_step': None, 'unwind_error': None, 'step_states': post_states,
    }


def execute_reverse_cutover(
    packet,
    *,
    now,
    kv_read,
    kv_write,
    load_merged_config,
    verify_active_approval,
    learning_query,
    promote_reinstate,
    snapshot_config=None,
    read_serving_table=None,
    check_worker_serves=None,
    before_step=None,
    readback_window=READBACK_WINDOW_SECONDS,
    readback_interval=READBACK_INTERVAL_SECONDS,
    clock=time.monotonic,
    sleep=time.sleep,
):
    """Execute a 5-step reverse cutover to the prior R33 object using the same validators.

    - Validates the sealed rollback packet before any write.
    - Runs `kv-config -> admission -> grant -> r33-row (verify archived) -> promotion (reinstate)`.
    - Resumable from `step_states` when a prior run stopped mid-way.
    - When `before_step(step)` raises an exception carrying a non-empty string `observed_mode`
      attribute (kill switch turned off / dry_run), stops immediately at the step boundary with 0
      further writes and NO unwind, returning `status='halted_by_kill_switch'`.
    - When `before_step(step)` raises any other exception (e.g. lock lost, execution window closed,
      run-time budget exceeded, worker check failure), propagates the exception directly with 0
      further writes and NO unwind so callers handle it without misreporting kill switch.
    - Post-write readbacks retry within `readback_window` (default 90s / 5s) to absorb Cloudflare
      KV edge cache lag; pre-write `check_prior` reads once and fails closed.
    - On mid-way failure, unwinds already-written steps (and unconditionally restores the failed
      step) in reverse order and returns `status='rollback_failed'`.
    - On full completion, returns `status='rolled_back'`.
    """
    packet_checksum = packet.get('packet_checksum') if isinstance(packet, dict) else None
    rb_kw = dict(window=readback_window, interval=readback_interval, clock=clock, sleep=sleep)

    def _fail_result(*, failed_step, error, steps_completed, receipts, unwind=None, states=None):
        unwind = unwind or {}
        return {
            'status': 'rollback_failed',
            'already_completed': False,
            'halted_before_step': None,
            'failed_step': failed_step,
            'error': str(error),
            'unwound': bool(unwind.get('unwound', False)),
            'steps_completed': list(steps_completed),
            'steps_unwound': list(unwind.get('steps_unwound', [])),
            'unwind_failed_step': unwind.get('unwind_failed_step'),
            'unwind_error': unwind.get('unwind_error'),
            'step_states': unwind.get('step_states', states),
            'packet_checksum': packet_checksum,
            'receipts': receipts,
        }

    if not isinstance(packet, dict) or packet.get('rollback') is not True:
        return _fail_result(
            failed_step='validate_packet',
            error='r33_switch:reverse_cutover_requires_rollback_packet',
            steps_completed=[], receipts={},
        )
    try:
        validate_packet(packet, now=now, rollback=True)
    except Exception as exc:
        return _fail_result(failed_step='validate_packet', error=exc, steps_completed=[], receipts={})

    try:
        observed = _observe_live_state(packet, kv_read=kv_read, learning_query=learning_query)
        states = step_states(packet, observed)
    except Exception as exc:
        return _fail_result(failed_step='observe', error=exc, steps_completed=[], receipts={})

    if all(states[name] == 'done' for name in STEPS):
        return {
            'status': 'rolled_back',
            'already_completed': True,
            'halted_before_step': None,
            'failed_step': None,
            'error': None,
            'unwound': False,
            'steps_completed': list(STEPS),
            'steps_unwound': [],
            'unwind_failed_step': None,
            'unwind_error': None,
            'step_states': states,
            'packet_checksum': packet_checksum,
            'receipts': {},
        }

    if states['kv-config'] == 'pending':
        try:
            old = packet['writes']['admission']['before']
            check_prior(
                packet['approval']['prior_runtime_approval'],
                live_prior=verify_active_approval(old),
                merged_config=load_merged_config(),
                admission=old,
                pointer=observed['pointer'],
            )
        except Exception as exc:
            return _fail_result(failed_step='check_prior', error=exc, steps_completed=[], receipts={}, states=states)

    granted_config = packet['approval']['configuration']['trading_config']
    steps_completed: list[str] = []
    receipts: dict[str, dict] = {}

    def _unwind_and_fail(step_name, exc, *, write_attempted):
        unwind = unwind_cutover_steps(
            packet,
            kv_read=kv_read,
            kv_write=kv_write,
            load_merged_config=load_merged_config,
            learning_query=learning_query,
            snapshot_config=snapshot_config,
            failed_step=step_name if write_attempted else None,
            readback_window=readback_window,
            readback_interval=readback_interval,
            clock=clock,
            sleep=sleep,
        )
        return _fail_result(
            failed_step=step_name,
            error=exc,
            steps_completed=steps_completed,
            receipts=receipts,
            unwind=unwind,
        )

    for step in STEPS:
        if step in ('kv-config', 'admission', 'grant') and states[step] == 'done':
            try:
                if step == 'kv-config':
                    _wait_merged_config(
                        load_merged_config, granted_config,
                        reason='worker_merged_config_not_the_granted_config', **rb_kw,
                    )
                if step == 'grant':
                    _wait_active_approval(
                        verify_active_approval, packet['admission'], packet['approval'],
                        reason='active_grant_not_the_cutover_grant', **rb_kw,
                    )
            except Exception as exc:
                return _unwind_and_fail(step, exc, write_attempted=True)
            steps_completed.append(step)
            continue

        if before_step is not None:
            try:
                before_step(step)
            except Exception as exc:
                observed_mode = getattr(exc, 'observed_mode', None)
                if isinstance(observed_mode, str) and observed_mode.strip():
                    return {
                        'status': 'halted_by_kill_switch',
                        'already_completed': False,
                        'halted_before_step': step,
                        'observed_mode': observed_mode,
                        'failed_step': None,
                        'error': str(exc),
                        'unwound': False,
                        'steps_completed': list(steps_completed),
                        'steps_unwound': [],
                        'unwind_failed_step': None,
                        'unwind_error': None,
                        'step_states': dict(states),
                        'packet_checksum': packet_checksum,
                        'receipts': receipts,
                    }
                # Non-kill-switch boundary abort (e.g. LockLostError, ExecutionWindowClosed,
                # worker check failure): propagate directly with 0 further writes and NO unwind.
                raise

        step_write_attempted = False
        try:
            if step in packet['writes']:
                write = packet['writes'][step]
                step_receipt = {}
                if step != 'kv-config':
                    _wait_merged_config(
                        load_merged_config, granted_config,
                        reason='worker_merged_config_not_the_granted_config', **rb_kw,
                    )
                if kv_read(write['key']) != write['before']:
                    raise _fail('live_value_changed_before_write:' + write['key'])
                if step == 'kv-config':
                    if check_worker_serves is not None:
                        step_receipt['worker_check'] = check_worker_serves()
                    if snapshot_config is not None:
                        step_receipt['snapshot_id'] = snapshot_config(
                            write['before'], write['after'], 'r33_rollback_' + packet['packet_checksum'][:16],
                        )
                    if kv_read(write['key']) != write['before']:
                        raise _fail('live_value_changed_before_write:' + write['key'])
                step_write_attempted = True
                kv_write(write['key'], write['after'])
                if step == 'kv-config':
                    _wait_merged_config(
                        load_merged_config, granted_config,
                        reason='worker_merged_config_not_the_granted_config', **rb_kw,
                    )
                if step == 'grant':
                    _wait_active_approval(
                        verify_active_approval, packet['admission'], packet['approval'],
                        reason='active_grant_not_the_cutover_grant', **rb_kw,
                    )
                next_states = _wait_step_states(
                    packet,
                    lambda st, s=step: st[s] == 'done',
                    kv_read=kv_read,
                    learning_query=learning_query,
                    **rb_kw,
                )
                if next_states is None:
                    raise _fail('step_readback_not_done:' + step)
                states = next_states
                receipts[step] = step_receipt
                steps_completed.append(step)
            elif step == 'r33-row':
                _wait_merged_config(
                    load_merged_config, granted_config,
                    reason='worker_merged_config_not_the_granted_config', **rb_kw,
                )
                _wait_active_approval(
                    verify_active_approval, packet['admission'], packet['approval'],
                    reason='active_grant_not_the_cutover_grant', **rb_kw,
                )
                live_obs = _observe_live_state(packet, kv_read=kv_read, learning_query=learning_query)
                live_row = live_obs['r33_row']
                if (live_row is None
                        or not all(live_row.get(k) == v for k, v in packet['ensemble_row'].items())
                        or live_row.get('state') != 'archived'
                        or live_row.get('production_effect') != 0):
                    raise _fail('r33_row_not_archived_for_reinstate')
                serving_path = packet['approval']['approved_r33_cutover']['calibration']['serving_table_path']
                if read_serving_table is not None:
                    from services.r33_crossfit_serving import table_bytes
                    if read_serving_table(serving_path) != table_bytes(packet['serving_table']):
                        raise _fail('stored_serving_table_differs')
                states = step_states(packet, live_obs)
                if states['r33-row'] != 'done':
                    raise _fail('r33_row_readback_mismatch')
                receipts['r33-row'] = {
                    'action': 'verified_archived_row',
                    'artifact_id': packet['ensemble_row']['artifact_id'],
                    'serving_table_path': serving_path,
                }
                steps_completed.append('r33-row')
            elif step == 'promotion':
                _wait_merged_config(
                    load_merged_config, granted_config,
                    reason='worker_merged_config_not_the_granted_config', **rb_kw,
                )
                _wait_active_approval(
                    verify_active_approval, packet['admission'], packet['approval'],
                    reason='active_grant_not_the_cutover_grant', **rb_kw,
                )
                step_write_attempted = True
                promo = promote_reinstate(packet)
                if not isinstance(promo, dict) or promo.get('status') != 'ok' or promo.get('readback_verified') is not True:
                    decision = promo.get('decision') if isinstance(promo, dict) else 'invalid_result'
                    raise _fail('promotion_reinstate_not_committed:' + str(decision))
                final_states = _wait_step_states(
                    packet,
                    lambda st: all(st[name] == 'done' for name in STEPS),
                    kv_read=kv_read,
                    learning_query=learning_query,
                    **rb_kw,
                )
                if final_states is None:
                    raise _fail('promotion_readback_incomplete')
                states = final_states
                receipts['promotion'] = promo
                steps_completed.append('promotion')
        except Exception as exc:
            return _unwind_and_fail(step, exc, write_attempted=step_write_attempted)

    return {
        'status': 'rolled_back',
        'already_completed': False,
        'halted_before_step': None,
        'failed_step': None,
        'error': None,
        'unwound': False,
        'steps_completed': steps_completed,
        'steps_unwound': [],
        'unwind_failed_step': None,
        'unwind_error': None,
        'step_states': states,
        'packet_checksum': packet_checksum,
        'receipts': receipts,
    }


# PG-native SQL (Card #954; not wired into live execution yet).
_R33_SWITCH_ENSEMBLE_ARTIFACT_COLS = (
    'artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, payload_json, '
    'payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, '
    'archive_uri, state, production_effect, created_at, updated_at'
)

R33_SWITCH_ENSEMBLE_ARTIFACT_BY_ID_PG_SQL = (
    f'SELECT {_R33_SWITCH_ENSEMBLE_ARTIFACT_COLS} '
    'FROM learning.active8_ensemble_artifacts_v1 WHERE artifact_id = $1'
)

R33_SWITCH_ENSEMBLE_POINTER_PG_SQL = (
    'SELECT singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum, '
    'promoted_at, promotion_reason, promotion_evidence_json '
    'FROM learning.active8_ensemble_pointer_v1 WHERE singleton_id = 1'
)

R33_SWITCH_RELEASE_REGISTRY_PG_SQL = (
    'SELECT artifact_id, model_name, version, candidate_type, state, artifact_path, metadata_path, '
    'training_run_id, training_manifest_path, trained_from_snapshot, evaluation_baseline_version, '
    'final_compared_to, feature_policy_version, checksum, source_run_date, is_monthly, '
    'offline_gate_status, offline_gate_decision, offline_gate_failed_gates, offline_evidence_json, '
    'live_gate_status, live_evidence_json, promotion_decision, approval_state, created_at, updated_at '
    "FROM learning.model_artifact_registry WHERE training_run_id = $1 AND candidate_type = 'oof_full_fit_release' "
    'ORDER BY legacy_rowid ASC'
)

R33_SWITCH_CHAMPION_POINTERS_PG_SQL = (
    'SELECT model_name, champion_version, champion_artifact_id, rollback_version, rollback_artifact_id, '
    'promoted_at, promotion_reason, promotion_evidence_json, updated_at '
    'FROM learning.model_champion_pointers ORDER BY legacy_rowid ASC'
)

R33_SWITCH_DELETE_CANDIDATE_PG_SQL = (
    'DELETE FROM learning.active8_ensemble_artifacts_v1 '
    "WHERE artifact_id = $1 AND state = 'candidate' AND production_effect = 0"
)
