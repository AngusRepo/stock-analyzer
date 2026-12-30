"""Reapply the same frozen L3/L4 full pool with updated account/risk constraints."""
from copy import deepcopy
import json
from datetime import datetime,timezone,timedelta

from services.l4_distribution import digest
from services.l4_distribution_runtime import forbidden_buy_reason_rank, run

# Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow).
PG_L4_REPLAN_REQUEST_BY_ID_SQL = (
    "SELECT request_id, source_plan_id, result_plan_id, request_json, created_at "
    "FROM paper.l4_replan_requests_v1 WHERE request_id = $1"
)
PG_L4_REPLAN_ACTIVATED_PLAN_BY_ID_SQL = (
    "SELECT plan_id, account_id, signal_date, policy_identity, activated, "
    "allocation_snapshot_id, payload_json, created_at "
    "FROM paper.l4_portfolio_plans_v1 "
    "WHERE plan_id = $1 AND account_id = 1 AND activated = 1"
)
PG_L4_REPLAN_HEAD_PLAN_SQL = (
    "SELECT p.plan_id, p.account_id, p.signal_date, p.policy_identity, p.activated, "
    "p.allocation_snapshot_id, p.payload_json, p.created_at "
    "FROM paper.l4_portfolio_head_v1 h "
    "JOIN paper.l4_portfolio_plans_v1 p ON h.plan_id = p.plan_id "
    "WHERE h.account_id = 1"
)
PG_L4_REPLAN_INSERT_REQUEST_SQL = (
    "INSERT INTO paper.l4_replan_requests_v1 (request_id, source_plan_id, request_json) "
    "VALUES ($1, $2, $3) ON CONFLICT (request_id) DO NOTHING"
)
PG_L4_REPLAN_UPDATE_RESULT_PLAN_SQL = (
    "UPDATE paper.l4_replan_requests_v1 SET result_plan_id = $1 "
    "WHERE request_id = $2 AND result_plan_id IS NULL"
)


def replan(*, plan_id, veto_symbols, reason, paper, learning, account_reader, publisher, leases, weight_caps=None,
           inherit_source_forbidden_buys=True, publish=True):
    from services.l4_replan_lease import replan_claim
    if not inherit_source_forbidden_buys and publish:
        raise ValueError('l4_replan_non_inherited_forbidden_cannot_publish')
    if (not inherit_source_forbidden_buys or not publish) and reason != 'infra_halt_rebuild':
        raise ValueError('l4_replan_infra_rebuild_reason_required')
    request={'source_plan_id':plan_id,'veto_symbols':sorted(set(veto_symbols)),
             'weight_caps':weight_caps or {},'reason':reason}
    if not inherit_source_forbidden_buys:
        request['inherit_source_forbidden_buys']=False
    request_id=digest(request)
    if publish:
        existing=paper.query('SELECT * FROM l4_replan_requests_v1 WHERE request_id=?',[request_id])
        if existing and existing[0].get('result_plan_id'):
            return {'status':'replanned','plan_id':existing[0]['result_plan_id'],'request_id':request_id}
    # Claim before snapshot/account reads. A timed-out HTTP caller does not own
    # this lease and cannot release a computation still running on Cloud Run.
    with replan_claim(leases) as fence:
        if fence is None:
            return {'status':'in_progress','request_id':request_id}
        def fenced_publish(plan, snapshot):
            fence()
            return publisher(plan, snapshot)
        return _replan_owned(plan_id=plan_id,veto_symbols=veto_symbols,reason=reason,
            paper=paper,learning=learning,account_reader=account_reader,publisher=fenced_publish,
            weight_caps=weight_caps,inherit_source_forbidden_buys=inherit_source_forbidden_buys,
            publish=publish,fence=fence)


def _replan_owned(*, plan_id, veto_symbols, reason, paper, learning, account_reader, publisher, weight_caps=None,
                  inherit_source_forbidden_buys=True, publish=True, fence=None):
    if not inherit_source_forbidden_buys and publish:
        raise ValueError('l4_replan_non_inherited_forbidden_cannot_publish')
    if (not inherit_source_forbidden_buys or not publish) and reason != 'infra_halt_rebuild':
        raise ValueError('l4_replan_infra_rebuild_reason_required')
    weight_caps=weight_caps or {}
    request={'source_plan_id':plan_id,'veto_symbols':sorted(set(veto_symbols)),'weight_caps':weight_caps,'reason':reason}
    if not inherit_source_forbidden_buys:
        request['inherit_source_forbidden_buys']=False
    request_id=digest(request)
    if publish:
        existing=paper.query('SELECT * FROM l4_replan_requests_v1 WHERE request_id=?',[request_id])
        if existing and existing[0].get('result_plan_id'):
            return {'status':'replanned','plan_id':existing[0]['result_plan_id'],'request_id':request_id}
    rows=paper.query('SELECT * FROM l4_portfolio_plans_v1 WHERE plan_id=? AND account_id=1 AND activated=1',[plan_id])
    if len(rows)!=1:
        raise ValueError('l4_replan_source_missing')
    source=json.loads(rows[0]['payload_json'])
    if (not veto_symbols and not weight_caps and reason not in ('account_risk_changed','infra_halt_rebuild')) or (set(veto_symbols)|set(weight_caps))-set(source['targets']):
        raise ValueError('l4_replan_veto_outside_pool')
    head=paper.query('SELECT p.* FROM l4_portfolio_head_v1 h JOIN l4_portfolio_plans_v1 p ON h.plan_id=p.plan_id WHERE h.account_id=1',[])
    if len(head)!=1:
        raise ValueError('l4_replan_head_missing')
    latest=json.loads(head[0]['payload_json'])
    if latest['signal_date']!=source['signal_date'] or latest['policy_identity']!=source['policy_identity']:
        raise ValueError('l4_replan_source_expired')
    rows=head
    source=latest
    from services.paired_nav_journal import read_allocation_context_from_paper
    saved=read_allocation_context_from_paper(paper.query,rows[0]['allocation_snapshot_id'])
    inputs=deepcopy(saved['payload']['content']['inputs'])
    policy=inputs['alpha_policy']['l4Distribution']
    if policy['artifact']['model_checksum']!=source['model_checksum']:
        raise ValueError('l4_replan_model_changed')
    started=datetime.now(timezone.utc)
    account=account_reader(source['signal_date'])
    observed=datetime.fromisoformat(account['observed_at'].replace('Z','+00:00'))
    if not started-timedelta(seconds=5)<=observed<=datetime.now(timezone.utc)+timedelta(seconds=5):
        raise ValueError('l4_replan_account_observation_stale')
    # Normal replan accumulates vetoes from the active plan; formal same-day infra-halt rebuild
    # recomputes from current account constraints only so an old risk-check-unavailable full-market
    # halt does not lock out every eligible symbol.
    inherited_forbidden=set(source.get('forbidden_buys',[])) if inherit_source_forbidden_buys else set()
    account_forbidden=set(account.get('forbidden_buys',[]))
    account['forbidden_buys']=sorted(account_forbidden|inherited_forbidden|set(veto_symbols))
    merged_reasons={}
    def _record_reason(sym, rsn):
        cleaned=rsn.strip() if isinstance(rsn,str) else ''
        if not cleaned:
            return
        existing=merged_reasons.get(sym)
        if existing is None or forbidden_buy_reason_rank(cleaned)<forbidden_buy_reason_rank(existing):
            merged_reasons[sym]=cleaned
    raw_account_reasons=account.get('forbidden_buy_reasons')
    if isinstance(raw_account_reasons,dict):
        for sym in sorted(account_forbidden):
            if sym in raw_account_reasons:
                _record_reason(sym, raw_account_reasons[sym])
    veto_reason=reason.strip() if isinstance(reason,str) and reason.strip() else 'veto'
    for sym in sorted(set(veto_symbols)):
        _record_reason(sym, veto_reason)
    if inherit_source_forbidden_buys:
        raw_source_reasons=source.get('forbidden_buy_reasons')
        if isinstance(raw_source_reasons,dict):
            for sym in sorted(inherited_forbidden):
                if sym in raw_source_reasons:
                    _record_reason(sym, raw_source_reasons[sym])
    account['forbidden_buy_reasons']={s: merged_reasons[s] for s in sorted(merged_reasons)}
    if not account.get('risk_limits') or not account.get('fees'):
        raise ValueError('l4_replan_canonical_risk_context_missing')
    if account.get('active_plan_id')!=source['plan_id']:
        raise ValueError('l4_replan_concurrent_change_retry')
    caps=dict(account.get('name_caps') or {})
    for symbol,cap in weight_caps.items():
        if not 0<=cap<=source['constraints']['name_cap']:
            raise ValueError('l4_replan_weight_cap_invalid')
        caps[symbol]=min(caps.get(symbol,1.),cap)
    account['name_caps']=caps
    policy['runtime']['account']=account
    if publish:
        paper.batch_execute([('INSERT INTO l4_replan_requests_v1(request_id,source_plan_id,request_json) VALUES(?,?,?) ON CONFLICT(request_id) DO NOTHING',
                             [request_id,plan_id,json.dumps(request,sort_keys=True)])])
    output=run(inputs['recommendations'],policy,return_history=inputs['return_history'],
               reward_ledger=inputs['opb_reward_ledger'])
    plan=output[0]['_l4_portfolio_plan']
    if plan['policy_identity']!=source['policy_identity']:
        raise ValueError('l4_replan_policy_changed')
    if not publish:
        if fence is not None:
            fence()
        canonical=json.dumps({k:v for k,v in plan.items() if k!='plan_id'},sort_keys=True,separators=(',',':'),allow_nan=False)
        return {'status':'computed','plan':plan,'canonical_payload':canonical,
                'allocation_snapshot_id':rows[0]['allocation_snapshot_id'],'request_id':request_id}
    publisher(plan,rows[0]['allocation_snapshot_id'])
    paper.batch_execute([('UPDATE l4_replan_requests_v1 SET result_plan_id=? WHERE request_id=? AND result_plan_id IS NULL',
                          [plan['plan_id'],request_id])])
    return {'status':'replanned','plan_id':plan['plan_id'],'request_id':request_id}
