"""board#249 Part B/C: tests for l4-policy-swing-entry-change-v1 add-only policy-chain link & manifest parity."""
from __future__ import annotations

from copy import deepcopy
import json
import importlib.util
from pathlib import Path
import pytest

from services.l4_policy_activation import (
    SWING_ENTRY_DEFAULTS,
    SWING_ENTRY_SCHEMA,
    SWING_ENTRY_VALUE_SCHEMA,
    apply_swing_entry_fields,
    apply_swing_entry_value_changes,
    expected_configuration,
    swing_entry_change_document,
    swing_entry_value_change_document,
    validate_swing_entry_fields,
)
from services.l4_release_packet import (
    POLICY_PACKET_SCHEMAS,
    prepare_policy_swing_entry_packet,
    prepare_policy_swing_entry_value_packet,
)

REPO = Path(__file__).resolve().parents[2]


def _load_activate_tool():
    spec = importlib.util.spec_from_file_location('activate_l4_policy_tool', REPO / 'tools/activate_l4_policy.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _base_configs():
    l4 = {
        'scope': 'paper',
        'policy_schema': 'l4-distribution-policy-v2',
        'opb': {'approved_policy_identity': 'a' * 64},
    }
    raw = {'position': {'maxPositions': 5}, 'fees': {'commission': 0.001425}, 'l4Distribution': deepcopy(l4)}
    merged = {
        'position': {'maxPositions': 5, 'minPositionValue': 30000},
        'fees': {'commission': 0.001425},
        'l4Distribution': deepcopy(l4),
    }
    risk = {'system': {'killSwitch': False}, 'portfolio': {'greenTargetExposure': 0.7}}
    receipt = {'schema_version': 'eng-receipt-v1', 'sha': 'b' * 40}
    return raw, merged, risk, receipt


def test_swing_entry_packet_is_add_only_and_roundtrips_through_expected_configuration():
    raw, merged, risk, receipt = _base_configs()
    fields = {
        'orWindowMinutes': 15,
        'rsThreshold': 0,
        'atrMultiplier': 1.5,
        'firstSignalStart': '09:20',
        'orTouchToleranceTicks': 0,
        'rsBetaAdjusted': False,
        'backfillCutoff': None,
        'signalRecheckMaxRetries': 1,
        'signalRecheckMaxWaitMs': 2000,
    }
    packet = prepare_policy_swing_entry_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        swing_entry_fields=fields,
        engineering_receipt=receipt,
        source_reference='board#249',
    )
    assert packet['schema_version'] == 'l4-policy-swing-entry-packet-v1'
    assert packet['schema_version'] in POLICY_PACKET_SCHEMAS
    assert packet['activation']['schema_version'] == SWING_ENTRY_SCHEMA
    assert packet['write_order'] == ['trading:config']
    assert packet['rollback_order'] == ['trading:config']
    assert packet['rollback_config'] == raw
    assert 'swingEntry' not in raw['position']
    assert packet['next_config']['position']['swingEntry'] == fields
    assert packet['next_merged_config']['position']['swingEntry'] == fields
    assert packet['next_risk_config'] == risk
    assert packet['activation']['previous_policy_checksum'] == packet['activation']['next_policy_checksum']

    next_trading, next_risk = expected_configuration(
        {'trading_config': merged, 'risk_config': risk},
        packet['activation'],
    )
    assert next_trading == packet['next_merged_config']
    assert next_risk == risk


def test_swing_entry_link_rejects_already_present_keys_and_invalid_values():
    raw, merged, risk, receipt = _base_configs()
    raw_with_existing = apply_swing_entry_fields(raw, {'orWindowMinutes': 15})
    with pytest.raises(ValueError, match='swing_entry_field_present:orWindowMinutes'):
        apply_swing_entry_fields(raw_with_existing, {'orWindowMinutes': 10})

    # Adding another absent field onto existing swingEntry succeeds.
    raw_two = apply_swing_entry_fields(raw_with_existing, {'atrMultiplier': 1.5})
    assert raw_two['position']['swingEntry'] == {'orWindowMinutes': 15, 'atrMultiplier': 1.5}

    invalid_payloads = [
        ({}, 'swing_entry_fields'),
        ({'unknownField': 1}, 'swing_entry_fields'),
        ({'orWindowMinutes': True}, 'swing_entry_or_window_minutes'),
        ({'orWindowMinutes': 12}, 'swing_entry_or_window_minutes'),
        ({'rsThreshold': '0'}, 'swing_entry_rs_threshold'),
        ({'rsThreshold': 0.25}, 'swing_entry_rs_threshold'),
        ({'atrMultiplier': 0}, 'swing_entry_atr_multiplier'),
        ({'atrMultiplier': float('nan')}, 'swing_entry_atr_multiplier'),
        ({'firstSignalStart': '09:17'}, 'swing_entry_first_signal_start'),
        ({'orWindowMinutes': 15, 'firstSignalStart': '09:15'}, 'swing_entry_first_signal_before_or_window'),
        ({'orTouchToleranceTicks': 1.5}, 'swing_entry_or_touch_tolerance_ticks'),
        ({'orTouchToleranceTicks': -1}, 'swing_entry_or_touch_tolerance_ticks'),
        ({'rsBetaAdjusted': 1}, 'swing_entry_rs_beta_adjusted'),
        ({'rsBetaAdjusted': 'false'}, 'swing_entry_rs_beta_adjusted'),
        ({'backfillCutoff': 1030}, 'swing_entry_backfill_cutoff'),
        ({'backfillCutoff': '10:32'}, 'swing_entry_backfill_cutoff'),
        ({'firstSignalStart': '09:20', 'backfillCutoff': '09:15'}, 'swing_entry_backfill_cutoff'),
        ({'signalRecheckMaxRetries': 9}, 'swing_entry_signal_recheck_max_retries'),
        ({'signalRecheckMaxWaitMs': -1}, 'swing_entry_signal_recheck_max_wait_ms'),
    ]
    for payload, err in invalid_payloads:
        with pytest.raises(ValueError, match=err):
            validate_swing_entry_fields(payload)

    # Fix 4: Split-link cross-field validation — link 1 adds backfillCutoff='09:25',
    # link 2 attempts to add firstSignalStart='09:30' (past existing backfillCutoff) -> MUST fail!
    raw_link1 = apply_swing_entry_fields(raw, {'backfillCutoff': '09:25'})
    with pytest.raises(ValueError, match='swing_entry_backfill_cutoff'):
        apply_swing_entry_fields(raw_link1, {'firstSignalStart': '09:30'})
    # Valid split-link: link 2 adds firstSignalStart='09:25' (<= existing backfillCutoff='09:25') -> succeeds!
    raw_link2 = apply_swing_entry_fields(raw_link1, {'firstSignalStart': '09:25'})
    assert raw_link2['position']['swingEntry'] == {'backfillCutoff': '09:25', 'firstSignalStart': '09:25'}
    # Split-link orWindowMinutes > existing firstSignalStart - 5 -> MUST fail!
    with pytest.raises(ValueError, match='swing_entry_first_signal_before_or_window'):
        apply_swing_entry_fields(raw_link2, {'orWindowMinutes': 25})

    # Non-paper scope rejected
    non_paper = deepcopy(merged)
    non_paper['l4Distribution']['scope'] = 'private_research'
    with pytest.raises(ValueError, match='swing_entry_change_source_policy'):
        swing_entry_change_document(
            non_paper,
            swing_entry_fields={'atrMultiplier': 1.5},
            engineering_receipt_checksum='a' * 64,
            source_reference='board#249',
        )


def test_swing_entry_value_change_link_enforces_from_to_cross_field_and_rollback():
    raw, merged, risk, receipt = _base_configs()
    # Link 1 (12/23): add all 9 default fields via add-only link
    p1 = prepare_policy_swing_entry_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        swing_entry_fields=deepcopy(SWING_ENTRY_DEFAULTS),
        engineering_receipt=receipt,
        source_reference='board#249-add',
    )
    # Link 2 (12/24): enable Arm ① (backfillCutoff null -> "10:30") & Arm ② (rsBetaAdjusted false -> true)
    changes = {
        'backfillCutoff': {'from': None, 'to': '10:30'},
        'rsBetaAdjusted': {'from': False, 'to': True},
    }
    p2 = prepare_policy_swing_entry_value_packet(
        raw_config=p1['next_config'],
        merged_config=p1['next_merged_config'],
        risk_config=p1['next_risk_config'],
        swing_entry_changes=changes,
        engineering_receipt=receipt,
        source_reference='board#249-enable-arms',
    )
    assert p2['schema_version'] == 'l4-policy-swing-entry-value-packet-v1'
    assert p2['schema_version'] in POLICY_PACKET_SCHEMAS
    assert p2['activation']['schema_version'] == SWING_ENTRY_VALUE_SCHEMA
    assert p2['write_order'] == ['trading:config']
    assert p2['rollback_order'] == ['trading:config']
    assert p2['rollback_config'] == p1['next_config']
    assert p2['next_config']['position']['swingEntry']['backfillCutoff'] == '10:30'
    assert p2['next_config']['position']['swingEntry']['rsBetaAdjusted'] is True
    assert p2['next_merged_config']['position']['swingEntry'] == p2['next_config']['position']['swingEntry']
    assert p2['activation']['previous_policy_checksum'] == p2['activation']['next_policy_checksum']

    # Full chain replay through expected_configuration
    t1, r1 = expected_configuration({'trading_config': merged, 'risk_config': risk}, p1['activation'])
    t2, r2 = expected_configuration({'trading_config': t1, 'risk_config': r1}, p2['activation'])
    assert t2 == p2['next_merged_config']
    assert r2 == risk

    # L4: tampered next_position_checksum rejected on both add-only and FROM:TO links
    tampered_p1 = deepcopy(p1['activation'])
    tampered_p1['next_position_checksum'] = '0' * 64
    with pytest.raises(ValueError, match='swing_entry_change'):
        expected_configuration({'trading_config': merged, 'risk_config': risk}, tampered_p1)
    tampered_p2 = deepcopy(p2['activation'])
    tampered_p2['next_position_checksum'] = '0' * 64
    with pytest.raises(ValueError, match='swing_entry_value_change'):
        expected_configuration({'trading_config': t1, 'risk_config': r1}, tampered_p2)

    # Strict FROM:TO failure cases
    populated = p1['next_merged_config']
    with pytest.raises(ValueError, match='swing_entry_value_changes'):
        apply_swing_entry_value_changes(populated, {})
    with pytest.raises(ValueError, match='swing_entry_value_field_not_allowed:unknownKey'):
        apply_swing_entry_value_changes(populated, {'unknownKey': {'from': 1, 'to': 2}})
    with pytest.raises(ValueError, match='swing_entry_value_spec:rsBetaAdjusted'):
        apply_swing_entry_value_changes(populated, {'rsBetaAdjusted': {'to': True}})
    with pytest.raises(ValueError, match='swing_entry_value_from_mismatch:backfillCutoff'):
        apply_swing_entry_value_changes(populated, {'backfillCutoff': {'from': '10:00', 'to': '10:30'}})
    # Strict bool vs int equality: False != 0
    with pytest.raises(ValueError, match='swing_entry_value_from_mismatch:rsBetaAdjusted'):
        apply_swing_entry_value_changes(populated, {'rsBetaAdjusted': {'from': 0, 'to': True}})
    with pytest.raises(ValueError, match='swing_entry_value_noop:rsBetaAdjusted'):
        apply_swing_entry_value_changes(populated, {'rsBetaAdjusted': {'from': False, 'to': False}})
    # Missing field on raw without swingEntry
    with pytest.raises(ValueError, match='swing_entry_section_missing'):
        apply_swing_entry_value_changes(raw, {'rsBetaAdjusted': {'from': False, 'to': True}})
    partial = apply_swing_entry_fields(raw, {'orWindowMinutes': 15})
    with pytest.raises(ValueError, match='swing_entry_value_field_missing:rsBetaAdjusted'):
        apply_swing_entry_value_changes(partial, {'rsBetaAdjusted': {'from': False, 'to': True}})
    # Invalid TO value (including non-5m backfillCutoff)
    with pytest.raises(ValueError, match='swing_entry_rs_beta_adjusted'):
        apply_swing_entry_value_changes(populated, {'rsBetaAdjusted': {'from': False, 'to': 'yes'}})
    with pytest.raises(ValueError, match='swing_entry_backfill_cutoff'):
        apply_swing_entry_value_changes(populated, {'backfillCutoff': {'from': None, 'to': '10:32'}})
    # Merged cross-field checks on value-change link
    with pytest.raises(ValueError, match='swing_entry_backfill_cutoff'):
        apply_swing_entry_value_changes(p2['next_merged_config'], {'firstSignalStart': {'from': '09:20', 'to': '10:35'}})
    with pytest.raises(ValueError, match='swing_entry_first_signal_before_or_window'):
        apply_swing_entry_value_changes(populated, {'orWindowMinutes': {'from': 15, 'to': 20}})
    # Non-paper scope rejected
    non_paper = deepcopy(populated)
    non_paper['l4Distribution']['scope'] = 'private_research'
    with pytest.raises(ValueError, match='swing_entry_value_change_source_policy'):
        swing_entry_value_change_document(
            non_paper,
            swing_entry_changes=changes,
            engineering_receipt_checksum='a' * 64,
            source_reference='board#249',
        )

    # CLI parser handles JSON strings with colons ("10:30", "09:20"), null, bool, numbers, and rejects malformed/NaN
    tool = _load_activate_tool()
    assert tool.parse_swing_entry_change_arg('backfillCutoff=null:"10:30"') == (
        'backfillCutoff', {'from': None, 'to': '10:30'},
    )
    assert tool.parse_swing_entry_change_arg('firstSignalStart="09:20":"09:25"') == (
        'firstSignalStart', {'from': '09:20', 'to': '09:25'},
    )
    assert tool.parse_swing_entry_change_arg('rsBetaAdjusted=false:true') == (
        'rsBetaAdjusted', {'from': False, 'to': True},
    )
    assert tool.parse_swing_entry_change_arg('rsThreshold=0:0.01') == (
        'rsThreshold', {'from': 0, 'to': 0.01},
    )
    for bad in ('backfillCutoff=null', 'rsThreshold=NaN:0.01', 'rsBetaAdjusted=false:true:extra', 'noequals'):
        with pytest.raises(SystemExit):
            tool.parse_swing_entry_change_arg(bad)


def test_kv_manifest_documents_position_swing_entry_with_matching_defaults():
    manifest = json.loads((REPO / 'config/kv/manifest.json').read_text(encoding='utf-8'))
    entry = manifest['keys']['trading:config']['fields']['position.swingEntry']
    assert entry['owner'] == 'trading:config'
    assert entry['optional'] is True
    assert entry['optuna'] is False
    assert entry['default'] == SWING_ENTRY_DEFAULTS
    assert 'prepare-swing-entry' in entry['written_by']
    assert 'prepare-swing-entry-value' in entry['written_by']
