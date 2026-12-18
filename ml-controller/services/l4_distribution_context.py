"""Authenticated Worker account/plan bridge. No inferred account balances."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import os
from urllib.parse import urlsplit


def worker_request(path, payload, *, transport=None):
    import httpx
    endpoint=os.environ.get('STOCKVISION_WORKER_URL','').strip().rstrip('/')
    token=os.environ.get('STOCKVISION_AUTH_TOKEN','').strip()
    url=urlsplit(endpoint)
    if url.scheme!='https' or not url.netloc or url.username or url.password or url.query or url.fragment or not token:
        raise ValueError('l4_distribution_worker_unconfigured')
    try:
        response=(transport or httpx.post)(endpoint+path,json=payload,
            headers={'Authorization':'Bearer '+token},timeout=45,follow_redirects=False)
    except httpx.RequestError:
        raise RuntimeError('l4_distribution_worker_transport_failed') from None
    if response.status_code!=200:
        raise RuntimeError('l4_distribution_worker_http_failed:'+str(response.status_code))
    return response.json()


def prepare_runtime_policy(*,policy,signal_date,predictions,manifest,account_reader=None,reward_reader=None,r33_rank_pool=None):
    from services.paired_nav_collection import baseline_model_identity
    from services.l4_distribution import validate_bundle
    from services.l3_equal_weight_bundle import is_r33_bundle
    frozen=deepcopy(policy)
    if frozen.get('scope')!='paper':
        raise ValueError('l4_distribution_paper_scope_required')
    identity=baseline_model_identity(manifest)
    validate_bundle(frozen['artifact'],l3_identity=identity,signal_date=signal_date)
    if is_r33_bundle(frozen['artifact']):
        # The attested rank pool is the only source of z/score/E-hat; it is frozen
        # with the predictions so replan and replay project the same numbers.
        from services.r33_rank_pool import validate_rank_pool
        if r33_rank_pool is None:
            raise ValueError('r33_rank_pool_required')
        validate_rank_pool(r33_rank_pool,predictions)
        if r33_rank_pool['signal_date']!=signal_date or r33_rank_pool['l3_identity']!=identity:
            raise ValueError('r33_rank_pool_identity_mismatch')
    elif r33_rank_pool is not None:
        raise ValueError('r33_rank_pool_without_r33_bundle')
    start=datetime.now(timezone.utc)
    account=(account_reader or (lambda day:worker_request('/api/internal/l4-distribution/account',{'signal_date':day})))(signal_date)
    if not account.get('risk_limits') or not account.get('fees'):
        raise ValueError('l4_distribution_canonical_risk_context_missing')
    observed=datetime.fromisoformat(account['observed_at'].replace('Z','+00:00'))
    if not start-timedelta(seconds=5)<=observed<=datetime.now(timezone.utc)+timedelta(seconds=5):
        raise ValueError('l4_distribution_account_observation_stale')
    frozen['runtime']={'signal_date':signal_date,'l3_identity':identity,'account':account,'predictions':deepcopy(predictions)}
    if r33_rank_pool is not None:
        frozen['runtime']['r33_rank_pool']=deepcopy(r33_rank_pool)
        # A holding the pool never saw keeps ehat_missing_reason=r33_rank_pool_missing
        # on its plan target; say so here too, since its decay exit cannot run today.
        unranked=sorted({str(h['symbol']) for h in account.get('holdings') or []}-{r['symbol'] for r in r33_rank_pool['rows']})
        if unranked:
            import logging
            logging.getLogger(__name__).warning('[L4] r33 rank pool has no row for held symbols=%s',unranked)
    from services.l4_execution_evidence import bind_calibration_packets
    frozen['runtime'].update(bind_calibration_packets(frozen,signal_date))
    from services.l4_opb_selection import MAX_EXIT_WINDOW, context_identity, is_exec_aware_reward, is_v2, is_v3
    if reward_reader is None and is_exec_aware_reward(frozen):
        # Execution-aware v3 learns from l4_opb_arm_replay_v3 (indexed on context_identity, known_date).
        def reward_reader():
            from services.d1_domain_client import client_proxy_for_domain
            opb_cfg = frozen.get('opb') or {}
            num_arms = max(1, len(opb_cfg.get('arms') or ()))
            window_obs = int(opb_cfg.get('reward_window_observations') or 60)
            warm_obs = int((opb_cfg.get('cutover_warm_start') or {}).get('max_observations') or 0)
            row_limit = (window_obs + warm_obs + MAX_EXIT_WINDOW) * num_arms * MAX_EXIT_WINDOW
            return client_proxy_for_domain('learning').query(
                'SELECT context_identity,signal_date,arm_digest,session_offset,schema_version,reward_semantic,'
                'row_kind,status,known_date,delta,market_piece,arm_exposure,base_exposure,'
                'arm_exec_exposure,base_exec_exposure,exit_window,exec_identical,weights_json,current_json '
                'FROM l4_opb_arm_replay_v3 '
                'WHERE context_identity=? AND known_date<=? '
                'ORDER BY known_date DESC,signal_date DESC,arm_digest,session_offset LIMIT ?',
                [context_identity(frozen, identity), signal_date, row_limit])
    elif reward_reader is None and is_v3(frozen):
        # v3 learns from the session-piece replay ledger, frozen into the plan inputs.
        # weights_json/current_json: selection zeroes the delta of an arm row whose book is base's.
        def reward_reader():
            from services.d1_domain_client import client_proxy_for_domain
            return client_proxy_for_domain('learning').query(
                'SELECT context_identity,signal_date,arm_digest,session_offset,schema_version,reward_semantic,'
                'row_kind,status,known_date,delta,market_piece,arm_exposure,base_exposure,weights_json,current_json '
                'FROM l4_opb_arm_replay_v2 '
                'WHERE context_identity=? AND known_date<=? ORDER BY signal_date,arm_digest,session_offset',
                [context_identity(frozen, identity), signal_date])
    elif reward_reader is None and is_v2(frozen):
        # v2 learns only from the full-information arm replay ledger. Rows are
        # frozen into the plan inputs, so replan/replay reproduce the choice.
        def reward_reader():
            from services.d1_domain_client import client_proxy_for_domain
            return client_proxy_for_domain('learning').query(
                'SELECT context_identity,signal_date,arm_digest,schema_version,known_date,delta,status '
                'FROM l4_opb_arm_replay_v1 WHERE context_identity=? AND known_date<=? ORDER BY signal_date,arm_digest',
                [context_identity(frozen, identity), signal_date])
    elif reward_reader is None:
        def reward_reader():
            from services.d1_domain_client import client_proxy_for_domain
            import json
            rows=client_proxy_for_domain('paper').query(
                'SELECT payload_json FROM l4_policy_account_rewards_v1 WHERE known_date<? ORDER BY known_date,receipt_id',
                [signal_date])
            receipts=[json.loads(row['payload_json']) for row in rows]
            execution_policy=account.get('execution_policy','legacy')
            return [row for row in receipts if row.get('execution_policy','legacy')==execution_policy]
    frozen['_account_rewards']=reward_reader() if (frozen.get('opb') or {}).get('enabled') else []
    return frozen


def publish_plan(plan, allocation_snapshot_id):
    import json
    canonical=json.dumps({k:v for k,v in plan.items() if k!='plan_id'},sort_keys=True,separators=(',',':'),allow_nan=False)
    result=worker_request('/api/internal/l4-distribution/plan',{'plan':plan,'canonical_payload':canonical,'allocation_snapshot_id':allocation_snapshot_id})
    if result.get('plan_id')!=plan['plan_id'] or result.get('status')!='stored':
        raise ValueError('l4_distribution_plan_publication_failed')
    return result
