"""Synthetic engineering input adapter; executes the real L4/OPB allocator."""
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from test_l4_distribution_runtime import fixture
from services.l4_distribution_runtime import run,distribution_policy_identity
from services.l4_distribution import digest
args=json.load(sys.stdin)
rows,policy,history=fixture();row=rows[0];row['symbol']='2330';row['sector']='TECH'
pred=policy['runtime']['predictions']['A'];identity=args['identity']
pred['ensemble_v2'].update(artifact_id=identity['artifact_id'],cohort_id=identity['cohort_id'],
    artifact_checksum=identity['payload_checksum'],base_artifact_set_checksum=identity['base_artifact_set_checksum'])
policy['scope']='private_research';policy['artifact'].pop('release');policy['artifact']['l3_identity']=identity
if args.get('model_family')=='full_mlp_median':
    from test_full_mlp_median import full_release
    from services.paper_strategy_mode import MLP_MODE
    policy['artifact']=full_release(policy['artifact'])
    from services.l4_mlp_weights import compact_candidate
    from services.l4_distribution_lifecycle import prepare_paper_release
    compact,_=compact_candidate(policy['artifact'])
    acceptance=compact['release']['validation_receipt']
    acceptance['model_checksum']=compact['model_checksum']
    acceptance['experiment_authorization']['model_checksum']=compact['model_checksum']
    policy['artifact']=prepare_paper_release(compact,acceptance,signal_date='2026-09-21')
    policy.update(scope='paper',operating_mode=MLP_MODE,strategy_role='B')
policy['constraints'].update(args['constraints'])
policy['runtime'].update(signal_date=args['account']['signal_date'],l3_identity=identity,account=args['account'],predictions={'2330':pred})
policy['runtime']['hmm_lineage']=args.get('hmm_lineage')
policy['runtime']['account']['forbidden_buys']=args['account'].get('forbidden_buys',[])
from services.l4_allocation_contract import native_opb_policy
policy['opb']=native_opb_policy(policy['constraints'])
policy['opb']['approved_policy_identity']=distribution_policy_identity(policy,identity)
# The Worker accepts only policy v2 (NEW-H1f): migrate with the activation chain's own policy_v2_from_v1,
# then plan under v2 so the plan's policy identity is the one the Worker config carries.
from services.l4_allocation_contract import V1_ALLOCATOR_DEFAULTS,policy_v2_from_v1
policy=policy_v2_from_v1({**policy,'constraints':{**V1_ALLOCATOR_DEFAULTS,**policy['constraints']}},
    lookback=252,cost_objective='entry_round_trip_v1')
# Under v2 the envelope is the account's risk limits (the Worker's l4AccountContext), carrying the v1 values.
c={**args['constraints']}
account=policy['runtime']['account']
account.setdefault('risk_limits',{'exposure_cap':.8,'name_cap':c.get('name_cap',.3),'max_positions':c.get('max_positions',5),
    'min_trade_value':.03*account['nav'],'buys_halted':False})
account.setdefault('fees',{'buy_cost':.001,'sell_cost':.004})
# v1 solved with min(policy cap, account cap); under v2 the account carries that tighter cap.
for key in ('exposure_cap','name_cap'):
    if key in c: account['risk_limits'][key]=min(account['risk_limits'][key],c[key])
result=run([row],policy,reward_ledger=args.get('reward_ledger',[]),return_history={'2330':history['A']},private_research=True)
plan=result[0].pop('_l4_portfolio_plan');unsigned={k:v for k,v in plan.items() if k!='plan_id'}
print(json.dumps({'policy':policy,'envelope':{'plan':plan,'canonical_payload':json.dumps(unsigned,sort_keys=True,separators=(',',':'),allow_nan=False),'allocation_snapshot_id':'e'*64}}))
