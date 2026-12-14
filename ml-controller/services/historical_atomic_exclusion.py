"""Truthful historical exclusion; never a prospective NAV success or credit."""
from datetime import datetime
from services.paired_nav_journal import digest

ERRORS=frozenset((
    'paired_nav:atomic_collection:historical_not_prospective',
    'paired_nav:atomic_daily:requires_allocation_and_native_execution',
    'paired_nav:atomic_candidate_setup:paired_nav_atomic_no_executable_plans',
))

def valid(collection):
    try:
        receipt=collection['historical_exclusion'];body={k:v for k,v in receipt.items() if k!='receipt_checksum'}
        old=receipt['original_collection'];manifest=receipt['manifest']
        restored={k:v for k,v in collection.items() if k!='historical_exclusion'};restored['status']=old['status']
        from services.paired_nav_pipeline import pipeline_shadow_errors
        frozen=datetime.fromisoformat(manifest['frozen_at'].replace('Z','+00:00'))
        return (receipt['schema_version']=='historical-atomic-exclusion-v1' and digest(body)==receipt['receipt_checksum']
            and collection['status']=='historical_not_prospective' and restored==old
            and 'historical_exclusion' not in old and set(pipeline_shadow_errors(old))==ERRORS
            and receipt['excluded_domain']=='atomic_native_comparison' and manifest['prospective']==0
            and manifest['snapshot_kind']=='allocation_context' and manifest['signal_date']=='2026-10-15'
            and manifest['source_run_id']==receipt['canonical_run_id']
            and manifest['snapshot_id']==collection['snapshot_id']
            and manifest['signal_date']==receipt['signal_date'] and receipt['trade_date']=='2026-10-16'
            and frozen.tzinfo is not None and frozen>=datetime.fromisoformat('2026-10-16T09:00:00+08:00')
            and receipt['nav_maturity_credit']==0 and receipt['promotion_allowed'] is False
            and receipt['prospective_credit'] is False and receipt['can_write_order'] is False
            and receipt['cold_receipt']['payload_checksum']==manifest['payload_checksum']
            and receipt['cold_receipt']['snapshot_id']==manifest['snapshot_id'])
    except (KeyError,TypeError,ValueError,RecursionError):return False
