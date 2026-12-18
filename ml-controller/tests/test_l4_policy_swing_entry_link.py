"""board#249 Part B/C: tests for l4-policy-swing-entry-change-v1 add-only policy-chain link & manifest parity."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import pytest

from services.l4_policy_activation import (
    SWING_ENTRY_DEFAULTS,
    SWING_ENTRY_SCHEMA,
    apply_swing_entry_fields,
    expected_configuration,
    swing_entry_change_document,
    validate_swing_entry_fields,
)
from services.l4_release_packet import POLICY_PACKET_SCHEMAS, prepare_policy_swing_entry_packet

REPO = Path(__file__).resolve().parents[2]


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


def test_kv_manifest_documents_position_swing_entry_with_matching_defaults():
    manifest = json.loads((REPO / 'config/kv/manifest.json').read_text(encoding='utf-8'))
    entry = manifest['keys']['trading:config']['fields']['position.swingEntry']
    assert entry['owner'] == 'trading:config'
    assert entry['optional'] is True
    assert entry['optuna'] is False
    assert entry['default'] == SWING_ENTRY_DEFAULTS
    assert 'prepare-swing-entry' in entry['written_by']
