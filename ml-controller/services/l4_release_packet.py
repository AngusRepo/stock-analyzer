"""Prepare a reviewable local cutover packet. Never writes cloud configuration."""
from copy import deepcopy
from services.l4_allocation_contract import inherited_sparse_controls
from services.l4_distribution import digest,validate_bundle
from services.l4_distribution_lifecycle import prepare_paper_release
from services.l4_distribution_runtime import distribution_policy_identity,validate_opb_policy
from services.l4_opb_selection import POLICY_SCHEMA,is_v2,validate_constraints


def prepare_packet(*,current_config,candidate,acceptance,source_evidence,l3_identity,constraints,signal_date,current_l3_identity=None,current_plan_id=None,nav_candidate=False,ensemble=None):
    if acceptance.get('source_evidence_checksum')!=digest(source_evidence):
        raise ValueError('l4_release_source_evidence_checksum_mismatch')
    allowed_scope = ('native_engineering_paper_execution' if acceptance.get('acceptance_mode')=='paper_experiment'
                     else 'paired_native_paper_execution')
    if source_evidence.get('scope')!=allowed_scope or source_evidence.get('complete') is not True:
        raise ValueError('l4_release_real_account_evidence_required')
    if candidate.get('l3_identity')!=l3_identity:
        raise ValueError('l4_release_current_l3_mismatch')
    # Require an incumbent readback separate from the target candidate.
    identity_keys=('artifact_id','cohort_id','payload_checksum','base_artifact_set_checksum')
    if (not isinstance(current_l3_identity,dict)
            or any(not isinstance(current_l3_identity.get(key),str) or not current_l3_identity[key].strip()
                   for key in identity_keys)):
        raise ValueError('l4_release_verified_current_l3_required')
    upgrading=current_config.get('l4Distribution') is not None
    if upgrading:
        prior=current_config['l4Distribution']['artifact']['l3_identity']
        if current_l3_identity!=prior or not isinstance(current_plan_id,str) or len(current_plan_id)!=64:
            raise ValueError('l4_upgrade_verified_current_l3_and_plan_required')
    elif current_l3_identity!=l3_identity and not nav_candidate:
        raise ValueError('l4_initial_cutover_cannot_change_l3')
    v2=is_v2(current_config.get('l4Distribution'))
    if v2:
        # Risk owns count/fees; a model release never changes allocator params.
        inherited=deepcopy(current_config['l4Distribution']['constraints'])
        if validate_constraints(constraints)!=inherited:
            raise ValueError('l4_release_native_sparse_controls_not_aligned')
    else:
        if constraints.get('max_positions')!=current_config['position']['maxPositions']:
            raise ValueError('l4_release_unapproved_position_count_change')
        if any(constraints.get(k)!=current_config['fees'][source] for k,source in [('buy_cost','commission')]):
            raise ValueError('l4_release_cost_mismatch')
        if abs(constraints['sell_cost']-current_config['fees']['commission']-current_config['fees']['tax'])>1e-12:
            raise ValueError('l4_release_cost_mismatch')
        inherited=inherited_sparse_controls(current_config)
        if any(key not in constraints or constraints[key]!=value for key,value in inherited.items()):
            raise ValueError('l4_release_native_sparse_controls_not_aligned')
    if not current_config.get('ranking',{}).get('enabled',True):
        raise ValueError('l4_release_allocator_disabled')
    if acceptance.get('acceptance_mode','comparative_promotion') == 'comparative_promotion':
        if source_evidence.get('paired_comparison_checksum') != digest(acceptance.get('paired_account_comparison')):
            raise ValueError('l4_release_paired_evidence_binding_missing')
    release=prepare_paper_release(candidate,acceptance,signal_date=signal_date)
    validate_bundle(release,l3_identity=l3_identity,signal_date=signal_date)
    opb=deepcopy(source_evidence.get('opb_policy'))
    if not isinstance(opb,dict) or opb.get('enabled') is not True:
        raise ValueError('l4_release_evaluated_opb_policy_required')
    shape={'policy_schema':POLICY_SCHEMA} if v2 else {}
    identity=distribution_policy_identity({**shape,'artifact':release,'constraints':constraints,'opb':opb},l3_identity)
    validate_opb_policy({**shape,'artifact':release,'constraints':constraints,'opb':opb},identity,signal_date,ensemble=ensemble)
    config=deepcopy(current_config)
    config['l4Distribution']={**shape,'scope':'paper','artifact':release,'constraints':deepcopy(constraints),'opb':opb}
    from services.l4_mlp_median import SCHEMA as MEDIAN_SCHEMA
    from services.l4_tabpack_median import SCHEMA as TABPACK_MEDIAN_SCHEMA
    from services.paper_strategy_mode import MLP_MODE, MODE, R33_MODE, TABPACK_MEDIAN_MODE, validate_model_mode
    from services.l3_equal_weight_bundle import is_r33_bundle
    if is_r33_bundle(release):
        config['l4Distribution'].update(operating_mode=R33_MODE,strategy_role='B')
        validate_model_mode(config['l4Distribution'])
    elif release['model'].get('residual_tabpack',{}).get('schema_version')==TABPACK_MEDIAN_SCHEMA:
        config['l4Distribution'].update(operating_mode=TABPACK_MEDIAN_MODE,strategy_role='B')
        validate_model_mode(config['l4Distribution'])
    elif release['model'].get('residual_mlp',{}).get('schema_version')==MEDIAN_SCHEMA:
        config['l4Distribution'].update(operating_mode=MLP_MODE,strategy_role='B')
        validate_model_mode(config['l4Distribution'])
    elif (current_config.get('l4Distribution') or {}).get('operating_mode') is not None:
        config['l4Distribution'].update(operating_mode=MODE,strategy_role='B')
        validate_model_mode(config['l4Distribution'])
    for field in ('l4AlphaEv','allocatorEvFusion'):
        config.pop(field,None)
    return {'schema_version':'l4-local-cutover-packet-v1','signal_date':signal_date,
        'inherited_sparse_controls':inherited,'previous_config_checksum':digest(current_config),'next_config_checksum':digest(config),
        'expected_l3_identity':current_l3_identity,'next_l3_identity':l3_identity,
        'l3_publication_qualification':('unchanged_incumbent' if current_l3_identity==l3_identity
            else 'native_nav_required' if nav_candidate else 'model_validation_required'),
        'l3_nav_gate_waived':False,
        'pending_release_checks':(['native_l3_nav_adoption' if nav_candidate else 'native_l3_model_validation']
            if current_l3_identity!=l3_identity else []),
        'release_kind':'nav_strategy_candidate' if nav_candidate else 'paired_upgrade' if upgrading else 'initial_cutover',
        'can_publish':False if nav_candidate else current_l3_identity==l3_identity,
        'execution_sequence':['verify_config_l3_and_plan_readbacks','drain_running_order_intents',
            'publish_next_config_invalidating_previous_model_targets',
            'promote_paired_l3_with_existing_atomic_bundle_controller_if_changed',
            'verify_both_model_readbacks','publish_fresh_plan_against_preserved_account_head'],
        'cross_database_atomicity':False,'transitional_execution':'fail_closed_new_targets_hard_risk_exits_continue','next_config':config,'rollback_config':deepcopy(current_config),
        'migration':'worker/domain-migrations/paper/0005_l4_distribution.sql',
        'expected_initial_plan_parent':current_plan_id,'reset_account':False,'delete_history':False,
        'training_executed':False,'remote_mutations_executed':False,
        'deployment_requires_separate_authorization':True,'source_evidence_checksum':digest(source_evidence)}


# S（v1）凍結的窗；只給 v1→v2 歷史 packet 用（board#134 ③，env fallback 已移除）。
S_ALLOCATOR_RETURN_HISTORY_LOOKBACK = 252


def prepare_policy_v2_packet(*,raw_config,merged_config,risk_config,risk_defaults,lookback,cost_objective,engineering_receipt,source_reference):
    """Reviewable v1 -> v2 owner move. Never writes cloud configuration.

    `merged_config` is the Worker-merged view the runtime approval pins; the
    raw KV gets the same owner moves so the merged readback equals the grant.
    """
    from services.l4_policy_activation import activation_document,next_trading_config
    from services.paired_nav_journal import digest as approval_digest
    if lookback!=S_ALLOCATOR_RETURN_HISTORY_LOOKBACK:
        raise ValueError('l4_policy_v2_lookback_changes_allocator_history')
    if approval_digest(raw_config.get('l4Distribution'))!=approval_digest(merged_config.get('l4Distribution')):
        raise ValueError('l4_policy_v2_merged_policy_not_raw')
    activation,next_merged,next_risk=activation_document(merged_config,risk_config,lookback=lookback,
        cost_objective=cost_objective,risk_defaults=risk_defaults,engineering_receipt_checksum=approval_digest(engineering_receipt),
        source_reference=source_reference)
    next_raw=next_trading_config(raw_config,l4=next_merged['l4Distribution'],
        scales=activation['circuit_position_scales'])
    return {'schema_version':'l4-policy-v2-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':next_risk,
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(next_risk),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:risk_config','trading:config'],'rollback_order':['trading:config','trading:risk_config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_risk_packet(*,raw_config,merged_config,risk_config,risk_fields,engineering_receipt,source_reference):
    """A risk-only link (G0b): add absent trading:risk_config fields; trading:config is not written.

    The first link reads the live raw/merged trading:config and raw trading:risk_config; a later
    link passes the previous packet's next_config / next_merged_config / next_risk_config."""
    from services.l4_policy_activation import risk_change_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_risk=risk_change_document(merged_config,risk_config,risk_fields=risk_fields,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_risk_raw_policy_not_merged_policy')
    return {'schema_version':'l4-policy-risk-packet-v1','activation':activation,
        'next_config':deepcopy(raw_config),'next_merged_config':deepcopy(merged_config),'next_risk_config':next_risk,
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(raw_config),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(next_risk),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:risk_config'],'rollback_order':['trading:risk_config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_risk_value_packet(*,raw_config,merged_config,risk_config,risk_changes,engineering_receipt,source_reference):
    """A risk value-change link (board#669 / #229): update existing whitelisted trading:risk_config fields;
    trading:config is not written.

    The first link reads the live raw/merged trading:config and raw trading:risk_config; a later
    link passes the previous packet's next_config / next_merged_config / next_risk_config."""
    from services.l4_policy_activation import risk_value_change_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_risk=risk_value_change_document(merged_config,risk_config,risk_changes=risk_changes,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_risk_value_raw_policy_not_merged_policy')
    return {'schema_version':'l4-policy-risk-value-packet-v1','activation':activation,
        'next_config':deepcopy(raw_config),'next_merged_config':deepcopy(merged_config),'next_risk_config':next_risk,
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(raw_config),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(next_risk),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:risk_config'],'rollback_order':['trading:risk_config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_risk_nested_add_packet(*,raw_config,merged_config,risk_config,risk_fields,engineering_receipt,source_reference):
    """A nested add-missing risk link (board#750 B1): add absent dotted trading:risk_config fields (depth >= 2)
    without overwriting existing keys; trading:config is not written."""
    from services.l4_policy_activation import risk_nested_add_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_risk=risk_nested_add_document(merged_config,risk_config,risk_fields=risk_fields,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_risk_nested_add_raw_policy_not_merged_policy')
    return {'schema_version':'l4-policy-risk-nested-add-packet-v1','activation':activation,
        'next_config':deepcopy(raw_config),'next_merged_config':deepcopy(merged_config),'next_risk_config':next_risk,
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(raw_config),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(next_risk),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:risk_config'],'rollback_order':['trading:risk_config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_fees_packet(*,raw_config,merged_config,risk_config,fees_fields,engineering_receipt,source_reference):
    """A fees link: add absent trading:config.fees fields (Wei 12/2: commissionDiscountFactor, the L4
    decision commission net of the month-end rebate). Only trading:config is written; the policy and
    risk_config stay. First link: the live raw/merged trading:config and raw risk_config; a later link
    passes the previous packet's next_config / next_merged_config / next_risk_config.

    The factor must equal strategy_ab.FEE_TERMS['discount_factor'] (validate_fees_fields): the
    monthly OOF gate (r33_monthly_lifecycle.gate_round_trip_cost, Wei 12/2), the monthly calibration
    cost (#390) and the A/B rebate terms read FEE_TERMS, not this field."""
    from services.l4_policy_activation import apply_fees_fields, fees_change_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_merged=fees_change_document(merged_config,fees_fields=fees_fields,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_fees_raw_policy_not_merged_policy')
    next_raw=apply_fees_fields(raw_config,fees_fields)
    # The Worker merges fees as {...defaults, ...raw.fees}: the raw write must show exactly the merged change.
    if any(next_merged['fees'].get(k)!=v for k,v in next_raw['fees'].items()):
        raise ValueError('l4_policy_fees_raw_not_merged_fees')
    return {'schema_version':'l4-policy-fees-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_swing_entry_packet(*,raw_config,merged_config,risk_config,swing_entry_fields,engineering_receipt,source_reference):
    """board#249 Part B/C: add absent trading:config.position.swingEntry fields (add-only). Only trading:config is
    written; policy and risk_config stay unchanged. Rollback restores the prior raw trading:config."""
    from services.l4_policy_activation import apply_swing_entry_fields, swing_entry_change_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_merged=swing_entry_change_document(merged_config,swing_entry_fields=swing_entry_fields,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_swing_entry_raw_policy_not_merged_policy')
    next_raw=apply_swing_entry_fields(raw_config,swing_entry_fields)
    if (next_merged['position'].get('swingEntry')!=next_raw['position'].get('swingEntry')
            or any(next_raw['position']['swingEntry'].get(k)!=v for k,v in swing_entry_fields.items())):
        raise ValueError('l4_policy_swing_entry_raw_not_merged_position')
    return {'schema_version':'l4-policy-swing-entry-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_swing_entry_value_packet(*,raw_config,merged_config,risk_config,swing_entry_changes,engineering_receipt,source_reference):
    """board#249 Part B/C (Wei 12/18 AQ): FROM:TO value-change link for existing trading:config.position.swingEntry
    fields. Only trading:config is written; policy and risk_config stay unchanged. Rollback restores prior raw KV."""
    from services.l4_policy_activation import apply_swing_entry_value_changes, swing_entry_value_change_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_merged=swing_entry_value_change_document(merged_config,swing_entry_changes=swing_entry_changes,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_swing_entry_value_raw_policy_not_merged_policy')
    next_raw=apply_swing_entry_value_changes(raw_config,swing_entry_changes)
    if next_merged['position'].get('swingEntry')!=next_raw['position'].get('swingEntry'):
        raise ValueError('l4_policy_swing_entry_value_raw_not_merged_position')
    return {'schema_version':'l4-policy-swing-entry-value-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_position_packet(*,raw_config,merged_config,risk_config,position_fields,engineering_receipt,source_reference):
    """A position link: add absent trading:config.position switches (board#644: l4SecondWaitingDeadlineFill,
    absent means off). Only trading:config is written; the policy and risk_config stay. First link: the live
    raw/merged trading:config and raw risk_config; a later link passes the previous packet's next_config /
    next_merged_config / next_risk_config."""
    from services.l4_policy_activation import apply_position_fields, position_change_document
    from services.paired_nav_journal import digest as approval_digest
    activation,next_merged=position_change_document(merged_config,position_fields=position_fields,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_position_raw_policy_not_merged_policy')
    next_raw=apply_position_fields(raw_config,position_fields)
    # The Worker merges position as {...defaults, ...raw.position}: every added switch must read back merged.
    if any(next_merged['position'].get(k)!=v or next_raw['position'].get(k)!=v for k,v in position_fields.items()):
        raise ValueError('l4_policy_position_raw_not_merged_position')
    return {'schema_version':'l4-policy-position-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


POLICY_PACKET_SCHEMAS=('l4-policy-v2-packet-v1','l4-policy-change-packet-v1','l4-policy-risk-packet-v1',
    'l4-policy-risk-nested-add-packet-v1',
    'l4-policy-risk-value-packet-v1','l4-policy-opb-packet-v1','l4-policy-fees-packet-v1',
    'l4-policy-allocation-packet-v1','l4-policy-circuit-scales-packet-v1',
    'l4-policy-circuit-dead-fields-packet-v1','l4-policy-adaptive-meta-packet-v1',
    'l4-policy-drawdown-halt-packet-v1','l4-policy-position-packet-v1',
    'l4-policy-swing-entry-packet-v1','l4-policy-swing-entry-value-packet-v1')


def prepare_policy_change_packet(previous,*,changes,engineering_receipt,source_reference):
    """Next link of the release chain: a v2 constraints change after `previous`.

    Derived offline from the previous packet's next configuration, so one
    release can review and stage P1..Pn before any of them is written to KV.
    """
    from services.l4_policy_activation import change_document
    from services.paired_nav_journal import digest as approval_digest
    if previous.get('schema_version') not in POLICY_PACKET_SCHEMAS:
        raise ValueError('l4_policy_change_previous_packet_invalid')
    activation,next_merged=change_document(previous['next_merged_config'],changes=changes,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    next_raw={**deepcopy(previous['next_config']),'l4Distribution':deepcopy(next_merged['l4Distribution'])}
    risk=previous['next_risk_config']
    return {'schema_version':'l4-policy-change-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk),
        'rollback_config':deepcopy(previous['next_config']),'rollback_risk_config':deepcopy(risk),
        'previous_config_checksum':approval_digest(previous['next_config']),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk),'next_risk_config_checksum':approval_digest(risk),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


PRIOR_SE_METHODS = frozenset({
    'overlap_floor',
    'account_daily_bootstrap',
    'execution_blocks',
    'account_and_execution_blocks',
})

# CR r11 F2 #2: exact frozen SHA-256 of `output/opb-ten-year-prior-20261222/prereg/opb_ten_year_870.json`.
FROZEN_OPB_PREREG_870_SHA256 = '2520e8fde04f9b588f867559c10b6ad11e2ea10bafba2dc1a6ab4535640bafd9'


def _validate_calendar_receipt(cal):
    """Verify calendar receipt dict written by `tools/opb_prior.py` (CR r11 F3)."""
    from datetime import date
    if not isinstance(cal, dict) or set(cal) != {'day_count', 'start_date', 'end_date', 'sha256'}:
        raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid')
    if type(cal['day_count']) is not int or cal['day_count'] < 1:
        raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid')
    sha = cal['sha256']
    if not isinstance(sha, str) or len(sha) != 64 or any(c not in '0123456789abcdef' for c in sha):
        raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid')
    for k in ('start_date', 'end_date'):
        v = cal[k]
        if not isinstance(v, str) or len(v) != 10:
            raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid')
        try:
            if date.fromisoformat(v).isoformat() != v:
                raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid')
        except ValueError:
            raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid') from None
    if cal['end_date'] < cal['start_date']:
        raise ValueError('l4_policy_opb_prior_evidence_calendar_invalid')


def expected_prior_se_spec_from_prereg(prereg_doc, *, mode='build'):
    """Derive expected prior SE method, params, bleed guard k, and allowed equivalent_sessions from frozen prereg v4.

    CR r11 F2 #3 & #5:
    - Generic `prior_se` / `prior_se_method` fallback paths are removed (only `opb-ten-year-prereg-870-v4` is accepted).
    - Reads `fixed.hac_lag`, `fixed.live_bleed_guard_k`, and `tests.switching.strength_grid` directly from prereg.
    - For `mode == 'append'`, validates both the append step's `overlap_floor` AND the original build's
      `base_se_method` / `base_se_method_params` via `build_spec`.
    """
    import math
    if not isinstance(prereg_doc, dict) or prereg_doc.get('schema') != 'opb-ten-year-prereg-870-v4':
        raise ValueError('l4_policy_opb_prior_prereg_invalid')
    fixed = prereg_doc.get('fixed')
    prior_sim = prereg_doc.get('prior_in_simulation')
    reward_cfg = prereg_doc.get('reward')
    tests_cfg = prereg_doc.get('tests')
    switching_cfg = tests_cfg.get('switching') if isinstance(tests_cfg, dict) else None
    if (not isinstance(fixed, dict) or type(fixed.get('hac_lag')) is not int
            or not isinstance(prior_sim, dict) or not isinstance(prior_sim.get('standard_error'), str)
            or not isinstance(reward_cfg, dict)
            or not isinstance(switching_cfg, dict)):
        raise ValueError('l4_policy_opb_prior_prereg_invalid')
    guard_k = fixed.get('live_bleed_guard_k')
    if isinstance(guard_k, bool) or not isinstance(guard_k, (int, float)) or not math.isfinite(guard_k) or guard_k <= 0:
        raise ValueError('l4_policy_opb_prior_prereg_invalid')
    strength_grid = switching_cfg.get('strength_grid')
    if (not isinstance(strength_grid, list) or not strength_grid
            or any(type(x) is not int or x < 1 for x in strength_grid)):
        raise ValueError('l4_policy_opb_prior_prereg_invalid')
    allowed_eq = tuple(strength_grid)

    has_bridge = isinstance(reward_cfg.get('bridge_to_live'), str) and bool(reward_cfg['bridge_to_live'].strip())
    if has_bridge:
        build_spec = {
            'se_method': 'account_and_execution_blocks',
            'params': {
                'hac_lag': int(fixed['hac_lag']),
                'bootstrap_block_length': 22,
                'bootstrap_replicates': 5000,
                'bootstrap_seed': 870,
                'execution_block_count': 40,
                'execution_ddof': 1,
                'equal_block_weight': True,
                'overlap_floor': False,
            },
            'live_bleed_guard_k': float(guard_k),
            'allowed_equivalent_sessions': allowed_eq,
        }
    else:
        build_spec = {
            'se_method': 'account_daily_bootstrap',
            'params': {
                'hac_lag': int(fixed['hac_lag']),
                'bootstrap_block_length': 22,
                'bootstrap_replicates': 5000,
                'bootstrap_seed': 870,
                'overlap_floor': False,
            },
            'live_bleed_guard_k': float(guard_k),
            'allowed_equivalent_sessions': allowed_eq,
        }
    if mode == 'append':
        # SPEC §20 + §20.1 #6 + CR r11 F2 #1: live append segment keeps overlap_floor, while
        # original build provenance (`base_se_method` / `base_se_method_params`) MUST pass `build_spec`.
        return {
            'se_method': 'overlap_floor',
            'params': {'overlap_floor': True},
            'base_spec': build_spec,
            'live_bleed_guard_k': float(guard_k),
            'allowed_equivalent_sessions': allowed_eq,
        }
    if mode != 'build':
        raise ValueError('l4_policy_opb_prior_evidence_invalid')
    return build_spec


def _verify_prior_evidence_bytes_with_meta(
    prior,
    prior_evidence_bytes,
    *,
    prereg_bytes=None,
    expected_prior_se_method=None,
):
    """Verify attached prior evidence file sha256, contents, calendar, and pinned prereg consistency (SPEC §11 #4 + §20 + §20.1 #6 + CR r11 F2/F3)."""
    import hashlib
    import json
    import math
    if prior_evidence_bytes is None:
        raise ValueError('l4_policy_opb_prior_evidence_required')
    if not isinstance(prior_evidence_bytes, (bytes, bytearray)) or not prior_evidence_bytes:
        raise ValueError('l4_policy_opb_prior_evidence_sha256_mismatch')
    actual_sha = hashlib.sha256(prior_evidence_bytes).hexdigest()
    if actual_sha != prior['evidence_sha256']:
        raise ValueError('l4_policy_opb_prior_evidence_sha256_mismatch')

    def _no_dup_pairs(items):
        keys = [k for k, _ in items]
        if len(keys) != len(set(keys)):
            raise ValueError('l4_policy_opb_prior_evidence_invalid')
        return dict(items)

    def _no_nonfinite(name):
        raise ValueError('l4_policy_opb_prior_evidence_invalid')

    try:
        ev_doc = json.loads(
            bytes(prior_evidence_bytes).decode('utf-8'),
            object_pairs_hook=_no_dup_pairs,
            parse_constant=_no_nonfinite,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise ValueError('l4_policy_opb_prior_evidence_invalid') from exc
    if not isinstance(ev_doc, dict):
        raise ValueError('l4_policy_opb_prior_evidence_invalid')

    nested_ev = ev_doc.get('evidence') if isinstance(ev_doc.get('evidence'), dict) else {}
    ev_through = ev_doc.get('evidence_through')
    if not isinstance(ev_through, str) or ev_through != prior['evidence_through']:
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:evidence_through')

    ev_reward = ev_doc.get('reward')
    if not isinstance(ev_reward, str) or ev_reward != prior['reward']:
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:reward')
    if 'reward' in nested_ev and nested_ev['reward'] != prior['reward']:
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:reward')

    ev_eref = ev_doc.get('arm_reference_exposure_cap')
    if (isinstance(ev_eref, bool) or not isinstance(ev_eref, (int, float))
            or not math.isfinite(ev_eref) or float(ev_eref) != float(prior['arm_reference_exposure_cap'])):
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:arm_reference_exposure_cap')
    if 'arm_reference_exposure_cap' in nested_ev:
        n_eref = nested_ev['arm_reference_exposure_cap']
        if (isinstance(n_eref, bool) or not isinstance(n_eref, (int, float))
                or not math.isfinite(n_eref) or float(n_eref) != float(prior['arm_reference_exposure_cap'])):
            raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:arm_reference_exposure_cap')

    ev_eq = ev_doc.get('equivalent_sessions')
    if type(ev_eq) is not int or ev_eq != prior['equivalent_sessions']:
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:equivalent_sessions')
    if 'equivalent_sessions' in nested_ev:
        n_eq = nested_ev['equivalent_sessions']
        if type(n_eq) is not int or n_eq != prior['equivalent_sessions']:
            raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:equivalent_sessions')

    ev_k = ev_doc.get('live_bleed_guard_k')
    if (isinstance(ev_k, bool) or not isinstance(ev_k, (int, float))
            or not math.isfinite(ev_k) or float(ev_k) != float(prior['live_bleed_guard_k'])):
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:live_bleed_guard_k')
    if 'live_bleed_guard_k' in nested_ev:
        n_k = nested_ev['live_bleed_guard_k']
        if (isinstance(n_k, bool) or not isinstance(n_k, (int, float))
                or not math.isfinite(n_k) or float(n_k) != float(prior['live_bleed_guard_k'])):
            raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:live_bleed_guard_k')

    # SPEC §20 + §20.1 #6: evidence receipt MUST declare `se_method` and match prereg.
    ev_se_method = ev_doc.get('se_method')
    if not isinstance(ev_se_method, str) or ev_se_method not in PRIOR_SE_METHODS:
        raise ValueError('l4_policy_opb_prior_evidence_se_method_invalid')
    if 'se_method' in nested_ev and nested_ev['se_method'] != ev_se_method:
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:se_method')
    ev_se_params = ev_doc.get('se_method_params')
    if ev_se_params is not None and not isinstance(ev_se_params, dict):
        raise ValueError('l4_policy_opb_prior_evidence_se_method_invalid')
    if 'se_method_params' in nested_ev and nested_ev['se_method_params'] != ev_se_params:
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:se_method_params')

    ev_mode = ev_doc.get('mode') or nested_ev.get('mode') or 'build'
    if ev_mode not in ('build', 'append'):
        raise ValueError('l4_policy_opb_prior_evidence_invalid')

    # CR r11 F3: account-daily bootstrap builds MUST carry a valid calendar provenance receipt.
    if ev_mode == 'build' and ev_se_method in ('account_daily_bootstrap', 'account_and_execution_blocks'):
        _validate_calendar_receipt(ev_doc.get('calendar'))
        if 'calendar' in nested_ev and nested_ev['calendar'] != ev_doc['calendar']:
            raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:calendar')

    base_se_method = ev_doc.get('base_se_method') if ev_mode == 'append' else None
    base_se_params = ev_doc.get('base_se_method_params') if ev_mode == 'append' else None
    base_ev_sha = ev_doc.get('base_evidence_sha256') if ev_mode == 'append' else None
    if ev_mode == 'append' and any(x is not None for x in (base_se_method, base_se_params, base_ev_sha)):
        if (not isinstance(base_se_method, str) or base_se_method not in PRIOR_SE_METHODS
                or not isinstance(base_se_params, dict)
                or not isinstance(base_ev_sha, str) or len(base_ev_sha) != 64
                or any(c not in '0123456789abcdef' for c in base_ev_sha)):
            raise ValueError('l4_policy_opb_prior_append_base_se_method_required')
        if base_se_method in ('account_daily_bootstrap', 'account_and_execution_blocks'):
            _validate_calendar_receipt(ev_doc.get('base_calendar'))

    # CR r11 F2 #2: pin the exact frozen prereg file SHA-256 (any modified or generic prereg file fails closed).
    prereg_sha = None
    parsed_prereg = None
    if prereg_bytes is not None:
        if not isinstance(prereg_bytes, (bytes, bytearray)) or not prereg_bytes:
            raise ValueError('l4_policy_opb_prior_prereg_invalid')
        prereg_sha = hashlib.sha256(prereg_bytes).hexdigest()
        if prereg_sha != FROZEN_OPB_PREREG_870_SHA256:
            raise ValueError('l4_policy_opb_prior_prereg_sha256_mismatch')
        try:
            parsed_prereg = json.loads(
                bytes(prereg_bytes).decode('utf-8'),
                object_pairs_hook=_no_dup_pairs,
                parse_constant=_no_nonfinite,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise ValueError('l4_policy_opb_prior_prereg_invalid') from exc

    # CR r11 F2 #4: non-overlap_floor (including append built from non-overlap_floor!) MUST provide --prereg;
    # --expected-prior-se-method is ONLY an additional check and can NEVER substitute for --prereg!
    needs_prereg = (
        ev_se_method != 'overlap_floor'
        or (ev_mode == 'append' and base_se_method is not None and base_se_method != 'overlap_floor')
    )
    if needs_prereg and parsed_prereg is None:
        raise ValueError('l4_policy_opb_prior_prereg_required')

    if expected_prior_se_method is not None:
        if not isinstance(expected_prior_se_method, str) or expected_prior_se_method not in PRIOR_SE_METHODS:
            raise ValueError('l4_policy_opb_prior_se_method_mismatch')
        if ev_se_method != expected_prior_se_method:
            raise ValueError('l4_policy_opb_prior_se_method_mismatch')

    if parsed_prereg is not None:
        expected_spec = expected_prior_se_spec_from_prereg(parsed_prereg, mode=ev_mode)
        if expected_prior_se_method is not None and expected_prior_se_method != expected_spec['se_method']:
            raise ValueError('l4_policy_opb_prior_se_method_prereg_mismatch')
        if ev_se_method != expected_spec['se_method']:
            raise ValueError('l4_policy_opb_prior_se_method_prereg_mismatch')
        if expected_spec['params']:
            if not isinstance(ev_se_params, dict):
                raise ValueError('l4_policy_opb_prior_se_method_prereg_mismatch:se_method_params')
            for pk, pv in expected_spec['params'].items():
                if ev_se_params.get(pk) != pv:
                    raise ValueError(f'l4_policy_opb_prior_se_method_prereg_mismatch:{pk}')
        # CR r11 F2 #1: append receipt MUST carry original build's se_method & params and pass build rules!
        if ev_mode == 'append':
            if base_se_method is None or base_se_params is None or base_ev_sha is None:
                raise ValueError('l4_policy_opb_prior_append_base_se_method_required')
            base_spec = expected_spec['base_spec']
            if base_se_method != base_spec['se_method']:
                raise ValueError('l4_policy_opb_prior_se_method_prereg_mismatch:base_se_method')
            for pk, pv in base_spec['params'].items():
                if base_se_params.get(pk) != pv:
                    raise ValueError(f'l4_policy_opb_prior_se_method_prereg_mismatch:base_{pk}')
        # CR r11 F2 #5: verify live_bleed_guard_k and prior strength (equivalent_sessions) against prereg!
        if float(prior['live_bleed_guard_k']) != float(expected_spec['live_bleed_guard_k']):
            raise ValueError('l4_policy_opb_prior_prereg_live_bleed_guard_k_mismatch')
        if prior['equivalent_sessions'] not in expected_spec['allowed_equivalent_sessions']:
            raise ValueError('l4_policy_opb_prior_prereg_equivalent_sessions_invalid')

    ev_arms = ev_doc.get('arms')
    pr_arms = prior['arms']
    if not isinstance(ev_arms, dict) or set(ev_arms) != set(pr_arms):
        raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:arms')
    required_arm_keys = {'mean', 'standard_error', 'sessions', 'residual_std'}
    for arm_digest, pr_entry in pr_arms.items():
        ev_entry = ev_arms[arm_digest]
        if (not isinstance(pr_entry, dict) or set(pr_entry) != required_arm_keys
                or not isinstance(ev_entry, dict) or set(ev_entry) != required_arm_keys):
            raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:arms')
        if type(ev_entry.get('sessions')) is not int or ev_entry['sessions'] != pr_entry['sessions']:
            raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:arms')
        for fkey in ('mean', 'standard_error', 'residual_std'):
            ev_val = ev_entry.get(fkey)
            pr_val = pr_entry.get(fkey)
            if (isinstance(ev_val, bool) or not isinstance(ev_val, (int, float))
                    or not math.isfinite(ev_val)
                    or isinstance(pr_val, bool) or not isinstance(pr_val, (int, float))
                    or not math.isfinite(pr_val)
                    or (fkey in ('standard_error', 'residual_std') and (float(ev_val) <= 0.0 or float(pr_val) <= 0.0))
                    or float(ev_val) != float(pr_val)):
                raise ValueError('l4_policy_opb_prior_evidence_content_mismatch:arms')
    return actual_sha, ev_se_method, prereg_sha, base_se_method


def _verify_prior_evidence_bytes(
    prior,
    prior_evidence_bytes,
    *,
    prereg_bytes=None,
    expected_prior_se_method=None,
):
    """Verify attached prior evidence file sha256 AND contents match opb.prior (SPEC §11 #4 + §20 + CR r4/r11)."""
    actual_sha, _, _, _ = _verify_prior_evidence_bytes_with_meta(
        prior,
        prior_evidence_bytes,
        prereg_bytes=prereg_bytes,
        expected_prior_se_method=expected_prior_se_method,
    )
    return actual_sha


def prepare_policy_opb_packet(*,raw_config,merged_config,risk_config,opb,engineering_receipt,source_reference,
                              ensemble=None,score_weighting_calibrations_receipt=None,prior_evidence_bytes=None,
                              prereg_bytes=None,expected_prior_se_method=None):
    """A link that replaces the v2 relative-arms (or v3) OPB block with the explicit v3 block `opb`.

    Only trading:config is written; risk_config and every other policy field stay. The first
    link reads the live raw/merged trading:config and raw trading:risk_config; a later link (or
    one continuing packet k of a live chain) passes that packet's next_config /
    next_merged_config / next_risk_config."""
    from services.l4_policy_activation import opb_change_document
    from services.l4_opb_selection import max_per_sector_bounds
    from services.paired_nav_journal import digest as approval_digest
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_opb_raw_policy_not_merged_policy')
    activation,next_merged=opb_change_document(merged_config,opb=opb,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference,
        ensemble=ensemble)
    # SPEC §11 #4 + §20 + §20.1 #6 + CR r4/r11: when opb.prior is present, verify both the attached evidence
    # file's sha256 AND contents (arms, evidence_through, reward, arm_reference_exposure_cap, se_method,
    # base_se_method on append, calendar receipt, and pinned prereg consistency).
    verified_prior_sha = None
    verified_prior_se_method = None
    verified_prereg_sha = None
    verified_prior_base_se_method = None
    if 'prior' in opb:
        (
            verified_prior_sha,
            verified_prior_se_method,
            verified_prereg_sha,
            verified_prior_base_se_method,
        ) = _verify_prior_evidence_bytes_with_meta(
            opb['prior'],
            prior_evidence_bytes,
            prereg_bytes=prereg_bytes,
            expected_prior_se_method=expected_prior_se_method,
        )
    elif prior_evidence_bytes is not None:
        raise ValueError('l4_policy_opb_prior_evidence_unexpected')
    elif prereg_bytes is not None or expected_prior_se_method is not None:
        raise ValueError('l4_policy_opb_prior_prereg_unexpected')
    # Enforce trading:risk_config.position.maxPerSectorRange at prepare-opb time when any arm declares max_per_sector.
    pos_risk = (risk_config or {}).get('position') if isinstance(risk_config, dict) else None
    if any(isinstance(arm, dict) and 'max_per_sector' in arm for arm in (opb.get('arms') or [])):
        bounds = max_per_sector_bounds({
            'max_per_sector': (pos_risk or {}).get('maxPerSector'),
            **({'max_per_sector_range': pos_risk['maxPerSectorRange']}
               if isinstance(pos_risk, dict) and 'maxPerSectorRange' in pos_risk else {}),
        })
        for arm in opb.get('arms') or []:
            if 'max_per_sector' in arm and (bounds is None or not bounds[0] <= arm['max_per_sector'] <= bounds[1]):
                raise ValueError('l4_distribution_opb_max_per_sector_out_of_range')
    next_raw={**deepcopy(raw_config),'l4Distribution':deepcopy(next_merged['l4Distribution'])}
    packet = {'schema_version':'l4-policy-opb-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}
    if score_weighting_calibrations_receipt is not None:
        packet['score_weighting_calibrations_receipt'] = deepcopy(score_weighting_calibrations_receipt)
    if verified_prior_sha is not None:
        packet['prior_evidence_sha256'] = verified_prior_sha
        packet['prior_se_method'] = verified_prior_se_method
    if verified_prior_base_se_method is not None:
        packet['prior_base_se_method'] = verified_prior_base_se_method
    if verified_prereg_sha is not None:
        packet['prior_prereg_sha256'] = verified_prereg_sha
    return packet


def prepare_policy_allocation_packet(*,raw_config,merged_config,risk_config,engineering_receipt,source_reference):
    """A link that removes the alphaFramework.allocation copies of v2-owned allocator knobs (NEW-H1f).

    Only trading:config is written; the policy and risk_config stay. The merged view is the Worker
    readback the grant pins, so the Worker must no longer default these keys before this link is
    activated (otherwise the merged readback keeps them and the step fails its readback). Starts at
    the live step or continues a chain like prepare_policy_opb_packet."""
    from services.l4_policy_activation import allocation_removal_document
    from services.paired_nav_journal import digest as approval_digest
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_allocation_raw_policy_not_merged_policy')
    activation,next_merged=allocation_removal_document(merged_config,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    next_raw=deepcopy(raw_config)
    raw_allocation=(next_raw.get('alphaFramework') or {}).get('allocation')
    if not isinstance(raw_allocation,dict):
        raise ValueError('l4_policy_allocation_raw_allocation_missing')
    # Raw KV may hold either alias of a knob (the Worker merge reads camel ?? snake): remove every alias, so
    # the written document cannot keep a copy the merged view no longer shows.
    from services.l4_policy_activation import V2_OWNED_ALLOCATION_ALIASES
    aliases=[alias for pair in V2_OWNED_ALLOCATION_ALIASES.values() for alias in pair]
    if not any(alias in raw_allocation for alias in aliases):
        raise ValueError('l4_policy_allocation_raw_nothing_to_remove')
    for alias in aliases:
        raw_allocation.pop(alias,None)
    return {'schema_version':'l4-policy-allocation-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_circuit_scales_packet(*,raw_config,merged_config,risk_config,engineering_receipt,source_reference):
    """A link that removes the retired circuit.positionScales.lossStreak once circuit.lossGuard.scale owns P5.

    Only trading:config is written; the policy and risk_config stay. Both raw and merged lose
    circuit.positionScales.lossStreak together so the Worker merged readback matches the grant.
    Starts at the live step or continues a chain like prepare_policy_allocation_packet."""
    from services.l4_policy_activation import circuit_scales_change_document
    from services.paired_nav_journal import digest as approval_digest
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_circuit_scales_raw_policy_not_merged_policy')
    activation,next_merged=circuit_scales_change_document(merged_config,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    next_raw=deepcopy(raw_config)
    raw_scales=(next_raw.get('circuit') or {}).get('positionScales')
    if not isinstance(raw_scales,dict) or 'lossStreak' not in raw_scales:
        raise ValueError('l4_policy_circuit_scales_raw_nothing_to_remove')
    del raw_scales['lossStreak']
    return {'schema_version':'l4-policy-circuit-scales-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_drawdown_halt_packet(*,raw_config,merged_config,risk_config,engineering_receipt,source_reference):
    """A link that moves circuit.drawdownHalt from trading:config to trading:risk_config.portfolio.drawdownHalt.

    Writes trading:risk_config first and trading:config second (rollback reverses the order) so any
    intermediate state has equal values on both keys and remains valid under the transition resolver.
    """
    from services.l4_policy_activation import drawdown_halt_move_document
    from services.paired_nav_journal import digest as approval_digest
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_drawdown_halt_raw_policy_not_merged_policy')
    activation,next_merged,next_risk=drawdown_halt_move_document(merged_config,risk_config,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    next_raw=deepcopy(raw_config)
    raw_circuit=next_raw.get('circuit')
    if not isinstance(raw_circuit,dict) or 'drawdownHalt' not in raw_circuit:
        raise ValueError('l4_policy_drawdown_halt_raw_missing')
    if raw_circuit['drawdownHalt']!=activation['moved_value']:
        raise ValueError('l4_policy_drawdown_halt_raw_mismatch')
    del raw_circuit['drawdownHalt']
    return {'schema_version':'l4-policy-drawdown-halt-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':next_risk,
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(next_risk),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:risk_config','trading:config'],'rollback_order':['trading:config','trading:risk_config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_circuit_dead_fields_packet(*,raw_config,merged_config,risk_config,engineering_receipt,source_reference):
    """A link that removes retired circuit.highVolReducedPosPct and optional positionScales.lossStreak (board#134 ②)."""
    from services.l4_policy_activation import circuit_dead_fields_change_document
    from services.paired_nav_journal import digest as approval_digest
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_circuit_dead_fields_raw_policy_not_merged_policy')
    activation,next_merged=circuit_dead_fields_change_document(merged_config,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    next_raw=deepcopy(raw_config)
    raw_circuit=next_raw.get('circuit')
    if not isinstance(raw_circuit,dict):
        raise ValueError('l4_policy_circuit_dead_fields_raw_circuit_missing')
    for path in activation['removed_circuit_paths']:
        if path=='highVolReducedPosPct':
            if 'highVolReducedPosPct' not in raw_circuit:
                raise ValueError('l4_policy_circuit_dead_fields_raw_missing:highVolReducedPosPct')
            del raw_circuit['highVolReducedPosPct']
        elif path=='positionScales.lossStreak':
            raw_scales=raw_circuit.get('positionScales')
            if not isinstance(raw_scales,dict) or 'lossStreak' not in raw_scales:
                raise ValueError('l4_policy_circuit_dead_fields_raw_missing:positionScales.lossStreak')
            del raw_scales['lossStreak']
    return {'schema_version':'l4-policy-circuit-dead-fields-packet-v1','activation':activation,
        'next_config':next_raw,'next_merged_config':next_merged,'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(next_raw),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['trading:config'],'rollback_order':['trading:config'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}


def prepare_policy_adaptive_meta_packet(*,raw_config,merged_config,risk_config,adaptive_params,engineering_receipt,source_reference):
    """A link that updates ml:adaptive_params.meta_layer.immutable_risk_boundaries to canonical code (board#134 ①/#676)."""
    from services.adaptive import CANONICAL_IMMUTABLE_RISK_BOUNDARIES
    from services.l4_policy_activation import ADAPTIVE_META_ALLOWED_PATH,adaptive_meta_change_document
    from services.paired_nav_execution_environment import project_adaptive_params_policy_identity
    from services.paired_nav_journal import digest as approval_digest
    if raw_config.get('l4Distribution')!=merged_config.get('l4Distribution'):
        raise ValueError('l4_policy_adaptive_meta_raw_policy_not_merged_policy')
    current_boundaries=((adaptive_params or {}).get('meta_layer') or {}).get('immutable_risk_boundaries')
    adaptive_meta_changes={
        ADAPTIVE_META_ALLOWED_PATH:{
            'from':deepcopy(current_boundaries),
            'to':list(CANONICAL_IMMUTABLE_RISK_BOUNDARIES),
        }
    }
    activation,next_adaptive=adaptive_meta_change_document(merged_config,adaptive_params,
        adaptive_meta_changes=adaptive_meta_changes,
        engineering_receipt_checksum=approval_digest(engineering_receipt),source_reference=source_reference)
    next_adaptive_identity=project_adaptive_params_policy_identity(next_adaptive)
    return {'schema_version':'l4-policy-adaptive-meta-packet-v1','activation':activation,
        'next_config':deepcopy(raw_config),'next_merged_config':deepcopy(merged_config),
        'next_risk_config':deepcopy(risk_config),
        'rollback_config':deepcopy(raw_config),'rollback_risk_config':deepcopy(risk_config),
        'next_adaptive_params':next_adaptive,'rollback_adaptive_params':deepcopy(adaptive_params),
        'next_adaptive_identity':next_adaptive_identity,
        'previous_config_checksum':approval_digest(raw_config),'next_config_checksum':approval_digest(raw_config),
        'previous_risk_config_checksum':approval_digest(risk_config),'next_risk_config_checksum':approval_digest(risk_config),
        'previous_adaptive_params_checksum':activation['previous_adaptive_params_checksum'],
        'next_adaptive_params_checksum':activation['next_adaptive_params_checksum'],
        'approved_policy_identity':activation['next_policy_identity'],
        'write_order':['ml:adaptive_params'],'rollback_order':['ml:adaptive_params'],
        'engineering_receipt':deepcopy(engineering_receipt),
        'remote_mutations_executed':False,'deployment_requires_separate_authorization':True}
