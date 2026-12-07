"""Risk-cap convergence replay (RISK-OWNER-CONVERGE phase 2, option C, 11/30). Local only; reads files, writes OUT_DIR.

Base: audits/swing-exit-replay-20261130/portfolio-formal/replay.py (hybrid replay, real origin/main allocator, exit arm A
= prod R33 rules: E-hat <= 0 next open, hard stop -10%, max 10 sessions). This copy adds the risk layers per day:
  market  : inputs/market_layers.json (risk_audit_log morning_setup for recorded days, marketRiskRuntime port otherwise)
            level -> trading:risk_config.portfolio {level}TargetExposure; P3/P4 maxPositionPct; P6 zone scale
            (circuit.positionScales.momentumZone RED .3 / YELLOW .7); halt on black or blocked
  account : P1 (p1Mdd.ts, 30 snapshots) and P5 (legacy p5Losses.ts last-5-sells, or evaluateBoundedLosses lossGuard)
Merge rules (--merge):
  current : exposure = level target; name cap = 0.25 x min(1, min(P1,P3/P4,P5,P6 pos) / 0.08)   (riskChain min +
            resolveCircuitAdjustedSingleNameCap, prod today)
  A       : exposure = level target x min(1, min(P1,P5,P6 pos) / 0.08); name cap = 0.25 fixed. P3/P4 are the
            market-weakness signal that the level already carries, so they are not applied a second time.
  B       : as current, but the name cap is floored at exposure / maxPositions, so five names can fill the exposure.
Other switches:
  --red-exposure X   red-level target exposure (prod 0.2)
  --held-add 0|1     1 lets the allocator top up held names (prod premarket_once_v1 forbids buys of held names)
  --lots board|odd   board = entrySizingLot (paperEntryTasks.ts: whole board lots when the budget buys >= 1 lot, the
                     remainder is dropped); odd = buy the full budget in shares (board lots + odd-lot remainder)
  --p5 legacy|guard  guard = evaluateBoundedLosses with the policy in P5_GUARD below (candidate values, not in prod KV)
De-risk (11/30 verify fix): portfolioDeRisk at the open on orange/red/black trade days (--derisk 1, default).
Adds (11/30 verify fix): a held name is topped up only when its target value exceeds the holding by >= minPositionValue.
Not modelled: OR15 / entry timing gates (entry at the open), intraday fills, OPB reward learning, P2/P7/P8/P9.
Usage: replay_risk.py OUT_DIR [--merge M] [--red-exposure X] [--held-add N] [--lots L] [--p5 P] [--skip-first K]
                              [--opb-arm ID] [--days N]"""
import sys, os, json, glob, math, time, argparse
import numpy as np
MAIN = '/Volumes/FireCuda/CloudCode/sv-wt/riskcap-main/ml-controller'   # detached worktree of origin/main 8e976533
sys.path.insert(0, MAIN)
from services.l4_opb_selection import arm_policies, risk_envelope, objective_costs
from services.l4_allocation_contract import risk_groups
from services.l4_position_constraints import position_constraints
from services.l4_portfolio import allocate
from services.l4_dated_risk import build_dated_risk, estimate_risk
from services.l4_execution_evidence import measured_five_session_covariance
from services.l4_sealed_execution import execution_inputs, aligned_covariance
from services.l4_numeric_contract import WEIGHT_SUPPORT

HERE = os.path.dirname(os.path.abspath(__file__))
GRID = '/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/audits/swing-exit-replay-20261130/portfolio-formal/inputs'
ap = argparse.ArgumentParser()
ap.add_argument('out'); ap.add_argument('--opb-arm', default='base'); ap.add_argument('--skip-first', type=int, default=0)
ap.add_argument('--days', type=int, default=0)
ap.add_argument('--merge', default='current', choices=['current', 'A', 'B'])
ap.add_argument('--red-exposure', type=float, default=0.2)
ap.add_argument('--held-add', type=int, default=0)
ap.add_argument('--lots', default='board', choices=['board', 'odd'])
ap.add_argument('--p5', default='legacy', choices=['legacy', 'guard'])
ap.add_argument('--layers', default=f'{HERE}/inputs/market_layers.json')
ap.add_argument('--derisk', type=int, default=1)
# RISK-E-SINGLE-OWNER variants (11/30): locked floor (allocator exposure cap = max(E, locked weight)); de-risk target
# market level target (prod today) or E (min(level target, E of the plan executing today)); trigger on orange+ only
# (prod deRiskExistingPositions) or whenever holdings exceed the target.
ap.add_argument('--locked-floor', type=int, default=0)
ap.add_argument('--derisk-target', default='market', choices=['market', 'E'])
ap.add_argument('--derisk-trigger', default='level', choices=['level', 'any'])   # 1 = prod portfolioDeRisk on orange/red/black trade days
args = ap.parse_args()
os.makedirs(args.out, exist_ok=True)

# ---- prod values (trading:config / trading:risk_config, read-only 11/30) ----
POLICY = {'policy_schema': None, 'scope': 'paper',
  'constraints': {"alpha_strength": 1.0, "cluster_edge_threshold": None, "cluster_threshold_quantile": 0.9,
    "covariance_horizon_sessions": 5, "l2_penalty": 0.0, "max_cluster_weight": 0.55, "risk_aversion": 2.0,
    "sector_concentration_cap": 0.5, "turnover_penalty": 0.0, "return_history_lookback_sessions": 252,
    "cost_objective": "entry_round_trip_v1"},
  'opb': {"schema_version": "l4-opb-relative-arms-v2", "enabled": True, "reward_window_observations": 60,
    "reward_half_life_observations": 20.0, "arms": [{"id": "base"},
      {"id": "diversified_alpha", "exposure_fraction": 0.92, "name_fraction": 1.0},
      {"id": "diversified_all_eligible", "exposure_fraction": 0.9, "name_fraction": 0.88},
      {"id": "liquidity_diversified", "exposure_fraction": 0.88, "name_fraction": 0.96},
      {"id": "conservative_diversified", "exposure_fraction": 0.8, "name_fraction": 0.8},
      {"id": "high_score_conservative", "exposure_fraction": 0.8200000000000001, "name_fraction": 1.0}]},
  'sealedExecution': {"schema_version": "l4-sealed-execution-v1", "rotation_mode": "selected_ready_or_filled",
    "expiry": "retain_until_next_seal", "require_matched_risk_horizon": True, "minimum_covariance_windows": 20}}
FEE, TAX, MIN_COMM = 0.001425, 0.003, 20.0
MAX_POS, MIN_POS_VALUE, DAILY_BUY = 5, 30000.0, 800000.0
NAME_CAP_CFG, CIRCUIT_BASE_POS = 0.25, 0.08
DD_START, DD_HALT, MDD_FLOOR = 0.03, 0.15, 0.2
P5_SCALE, P6_SCALE = 0.5, {'RED': 0.3, 'YELLOW': 0.7, 'GREEN': 1.0}
TARGET = {'green': 0.95, 'yellow': 0.68, 'orange': 0.45, 'red': args.red_exposure, 'black': 0.0, 'blocked': 0.0}
# Candidate lossGuard (prod KV has none): 3 losing stop-outs among the latest 5 within 20 sessions; released 10
# sessions after the most recent loss.
P5_GUARD = dict(lookback=20, release=10, max_closed=5, min_closed=3, min_loss=0.0)
HARD = {'max_per_sector': 2, 'correlation_threshold': 0.7, 'correlation_window': 60, 'min_correlation_overlap': 20}
NAV0 = 1_000_000.0
RULE = dict(decay=True, stop=-0.10, max_hold=10)

# ---- inputs ----
g = np.load(f'{GRID}/grid.npz')
O, H, L, C = g['O'], g['H'], g['L'], g['C']
sessions = [str(s) for s in g['sessions']]; symbols = [str(s) for s in g['symbols']]
symi = {s: i for i, s in enumerate(symbols)}; NT = len(sessions); tix = {d: i for i, d in enumerate(sessions)}
ehat = {(str(s), str(d)): float(v) for s, d, v in zip(g['ehat_sym'], g['ehat_date'], g['ehat_val'])}
pool = {}
for (s, d) in ehat: pool.setdefault(d, set()).add(s)
censored = set(str(x) for x in g['censored'])
signal_days = sorted(d for d in pool if d not in censored and d in tix and tix[d] + 1 < NT)
if args.days: signal_days = signal_days[:args.days]
stocks = json.load(open(f'{GRID}/stocks.json'))[0]['results']
sid2sym = {int(r['id']): str(r['symbol']) for r in stocks}
sector = {str(r['symbol']): (r['sector'] or None) for r in stocks}
legacy = {}
for f in sorted(glob.glob(f'{GRID}/legacy_prices/*.json')):
    for r in json.load(open(f))[0]['results']:
        s = sid2sym.get(int(r['stock_id']))
        if s in symi and r['adj_close'] and r['adj_close'] > 0: legacy.setdefault(s, {})[r['date']] = float(r['adj_close'])
for s, v in legacy.items():
    if v: v[max(v)] = None
LAYERS = json.load(open(args.layers))['days']
MISSING_LAYER = []

def market(trade_day):
    """Account-independent layers for the morning of trade_day (the session that executes the plan)."""
    m = LAYERS.get(trade_day)
    if m is None: MISSING_LAYER.append(trade_day); return 0., True, 0., 1.   # fail closed, like a blocked level
    halt = bool(m.get('halt_new_buys')) or m['level'] in ('black', 'blocked')
    return TARGET[m['level']], halt, float(m['p3p4_pos_pct']), P6_SCALE.get(m.get('p6_zone') or 'GREEN', 1.)

def price_rows(syms, t):
    d = sessions[t]; out = []
    for s in syms:
        i = symi[s]; bars = [{'date': k, 'adj_close': v} for k, v in sorted(legacy.get(s, {}).items()) if k < sessions[0]]
        bars += [{'date': sessions[k], 'adj_close': float(C[i, k]) if np.isfinite(C[i, k]) else None} for k in range(t + 1)]
        out.append({'symbol': s, 'prices': bars})
    return out

def limits(st, t):
    """Exposure cap and name cap for the plan executed on session t + 1, per --merge."""
    tgt, mhalt, p34, p6 = market(sessions[t + 1])
    p1, p1halt = p1_pos(st); p5 = p5_pos(st, t)
    acct = min(p1, p5, CIRCUIT_BASE_POS * p6)
    halt = mhalt or p1halt
    if args.merge == 'A':
        exposure = tgt * min(1., acct / CIRCUIT_BASE_POS); name = NAME_CAP_CFG
    else:
        exposure = tgt
        name = NAME_CAP_CFG * min(1., min(acct, p34) / CIRCUIT_BASE_POS)
        if args.merge == 'B': name = max(name, exposure / MAX_POS)
    pre_halt = exposure
    if halt: exposure, name = 0., 0.
    return {'exposure': exposure, 'Ed': pre_halt, 'name': name, 'halt': halt, 'target': tgt,
            'binding': {'p1': p1 < CIRCUIT_BASE_POS, 'p34': p34 < CIRCUIT_BASE_POS, 'p5': p5 < CIRCUIT_BASE_POS, 'p6': p6 < 1}}

def plan_for(d, t, st, opb_arm):
    held = st['pos']
    marks = {s: float(C[symi[s], t]) for s in held}
    nav = st['cash'] + sum(p['shares'] * marks[s] for s, p in held.items())
    cands = pool.get(d, set())
    syms = sorted(cands | set(held))
    packet = build_dated_risk(price_rows(syms, t), signal_date=d, lookback=POLICY['constraints']['return_history_lookback_sessions'])
    dated = estimate_risk(packet, syms)
    lim = limits(st, t)
    locked_w = sum(held[s]['shares'] * marks[s] / nav for s in held if (s, d) not in ehat)
    lim['E'] = lim['exposure']
    if args.locked_floor and locked_w > lim['exposure']: lim = {**lim, 'exposure': min(1., locked_w + 1e-9)}
    risk_limits = {'exposure_cap': lim['exposure'], 'max_positions': MAX_POS, 'min_trade_value': MIN_POS_VALUE,
                   'name_cap': lim['name'], 'buys_halted': lim['halt'], **HARD}
    account = {'risk_limits': risk_limits, 'fees': {'buy_cost': FEE, 'sell_cost': FEE + TAX}}
    envelope = risk_envelope(account, nav)
    arm = next(a for a in arm_policies(POLICY, envelope) if a['id'] == opb_arm)
    rows = {s: {'symbol': s, 'sector': sector.get(s), 'eligible_for_pending_buy': 1} for s in cands}
    holdings = {s: {'symbol': s, 'sector': sector.get(s), 'market_value': held[s]['shares'] * marks[s]} for s in held}
    constraints, groups, pressure, horizon, _ = risk_groups(syms, packet, rows, holdings, dict(arm['constraints']), dated_covariance_packet=dated)
    cov = np.asarray(dated['covariance']).reshape(len(syms), len(syms)) * horizon
    ex_cfg, unc, buy_x, sell_x = execution_inputs(POLICY, {}, syms, 'replay', d, horizon)
    five = measured_five_session_covariance(packet, syms, POLICY['sealedExecution']['minimum_covariance_windows'])
    cov, hev = aligned_covariance(ex_cfg, {'five_session_risk_evidence': five}, syms, d, horizon, cov)
    current = [holdings[s]['market_value'] / nav if s in holdings else 0. for s in syms]
    locked = {s for s in held if (s, d) not in ehat}
    gross = [ehat.get((s, d), 0.) for s in syms]
    capital = min(1., sum(current) + st['cash'] / nav)
    forbidden = set(dated['forbidden_buys']) | (set(hev.get('forbidden_buys', [])) if hev else set())
    if not args.held_add: forbidden |= set(held)
    if lim['halt']: forbidden |= set(syms)
    membership, excluded = position_constraints(syms, rows, holdings, packet, risk_limits)
    objective = objective_costs(constraints['buy_cost'] + buy_x, constraints['sell_cost'] + sell_x, POLICY['constraints']['cost_objective'])
    kw = dict(symbols=syms, expected_gross=gross, covariance=cov, membership_groups=membership, excluded_pairs=excluded,
              trade_uncertainty=unc, buy_cost_adjustments=buy_x, sell_cost_adjustments=sell_x, current_weights=current,
              capital_available=capital, name_caps={}, locked_symbols=locked, forbidden_buys=forbidden,
              exposure_groups=groups, turnover_pressure=pressure, objective_costs=objective, **constraints)
    try: res = allocate(**kw)
    except ValueError as e:
        if str(e) != 'l4_portfolio_optimality_not_certified': raise
        res = allocate(**kw, time_limit=180.); st['retries'] = st.get('retries', 0) + 1
    return {'weights': res['weights'], 'locked': locked, 'nav': nav, 'exposure_cap': constraints['exposure_cap'],
            'name_cap': constraints.get('name_cap', lim['name']), 'groups': groups, 'halt': lim['halt'], 'lim': lim}

def p1_pos(st):
    snaps = st['snaps'][-30:]; pos = CIRCUIT_BASE_POS; halt = False
    if len(snaps) >= 3:
        cur, mx = snaps[-1], max(snaps); dd = (mx - cur) / mx if mx > 0 else 0.
        if dd > DD_HALT: halt, pos = True, 0.
        elif dd > DD_START: pos = CIRCUIT_BASE_POS * max(MDD_FLOOR, (DD_HALT - dd) / (DD_HALT - DD_START))
    return pos, halt

def p5_pos(st, t):
    if args.p5 == 'legacy':
        last5 = st['sells'][-5:]
        stops = [x for x in last5 if x['reason'] == 'hard_stop']
        hit = len(last5) >= 3 and len(stops) >= 3 and sum(x['pnl'] < 0 for x in stops) >= 3
    else:
        # evaluateBoundedLosses, channel stopouts: closed trades sold within the latest `lookback` sessions (t is the
        # signal day; the plan runs on t + 1, whose morning window ends at t).
        recent = [x for x in st['sells'] if x['t'] > t - P5_GUARD['lookback'] and x['reason'] == 'hard_stop']
        closed = sorted(recent, key=lambda x: -x['t'])[:P5_GUARD['max_closed']]
        losses = [x for x in closed if x['pnl'] < -P5_GUARD['min_loss']]
        age = t - losses[0]['t'] if losses else -1
        hit = len(closed) >= P5_GUARD['min_closed'] and len(losses) >= 3 and 0 <= age < P5_GUARD['release']
    return CIRCUIT_BASE_POS * P5_SCALE if hit else CIRCUIT_BASE_POS

def sell(st, s, px, reason, t, log):
    p = st['pos'].pop(s); v = p['shares'] * px; cost = max(MIN_COMM, v * FEE) + v * TAX
    st['cash'] += v - cost
    pnl = v - cost - p['basis']
    st['sells'].append({'reason': reason, 'pnl': pnl, 't': t})
    log.append({'symbol': s, 'entry': sessions[p['entry_t']], 'exit': sessions[t], 'hold': t - p['entry_t'], 'reason': reason,
                'ret': pnl / p['basis'], 'pnl': pnl, 'entry_ehat': p['ehat']})

DERISK_LEVELS = ('orange', 'red', 'black')
def derisk(st, t, log, E=None):
    """portfolioDeRisk.ts buildPortfolioDeRiskPlan at the first intraday check (the open): when the trade day's level
    is orange or worse (marketRiskRuntime deRiskExistingPositions), sell the excess over targetExposure x NAV,
    weakest first. weakness = fiveSlotHoldingWeaknessScore without the constant tp1 term (loss x3, stop distance
    against the -10% swing stop, giveback after a >= 3% run-up)."""
    m = LAYERS.get(sessions[t])
    if not m or not st['pos']: return
    if args.derisk_trigger == 'level' and m['level'] not in DERISK_LEVELS: return
    if m['level'] == 'blocked': return   # missing market evidence halts buys; it is not a sell instruction
    px = {s: float(O[symi[s], t]) if np.isfinite(O[symi[s], t]) else p['last'] for s, p in st['pos'].items()}
    value = sum(p['shares'] * px[s] for s, p in st['pos'].items())
    tgt = TARGET[m['level']]
    if args.derisk_target == 'E' and E is not None: tgt = min(tgt, E)
    target = (st['cash'] + value) * tgt
    if value <= target: return
    def weakness(s):
        p = st['pos'][s]; cost = p['entry_px']; last = px[s]; pnl = (last - cost) / cost
        dist = (last - cost * (1 + RULE['stop'])) / last
        near = 24 if dist <= 0 else (0.02 - dist) / 0.02 * 18 if dist <= 0.02 else 0
        high = p.get('high', cost); mfe = max(0, (high - cost) / cost); give = max(0, (high - last) / cost)
        return max(0, -pnl * 100) * 3 + near + (min(15, give * 220) if mfe >= 0.03 and give >= 0.015 else 0)
    for s in sorted(st['pos'], key=lambda s: (-weakness(s), s)):
        if value <= target: break
        p = st['pos'][s]; q = min(p['shares'], math.ceil((value - target) / px[s])); value -= q * px[s]
        if q == p['shares']: sell(st, s, px[s], 'derisk', t, log)
        else:
            v = q * px[s]; cost = max(MIN_COMM, v * FEE) + v * TAX; frac = q / p['shares']
            st['cash'] += v - cost; st['sells'].append({'reason': 'derisk_reduce', 'pnl': v - cost - p['basis'] * frac, 't': t})
            p['basis'] *= 1 - frac; p['shares'] -= q

def lot_shares(budget, px):
    """entrySizingLot (board) or the full budget in shares (odd)."""
    if args.lots == 'board':
        lots = math.floor(budget / (px * 1000))
        if lots >= 1: return lots * 1000
    return math.floor(budget / px)

def run(opb_arm, skip_first):
    st = {'cash': NAV0, 'pos': {}, 'snaps': [], 'sells': []}
    trades, nav_path, plan_log = [], [], []
    plans = {}
    t_first = tix[signal_days[0]]
    for t in range(t_first, NT):
        d = sessions[t]
        plan = plans.get(t - 1)
        for s in [s for s, p in st['pos'].items() if p.get('pending') == 'decay']:
            if np.isfinite(O[symi[s], t]): sell(st, s, float(O[symi[s], t]), 'decay', t, trades)
        # De-risk target: the exposure E before a buy halt (a halt stops buying; it does not mean "sell to zero").
        if args.derisk: derisk(st, t, trades, plan['lim']['Ed'] if plan is not None else None)
        bought = 0.
        if plan is not None and not plan['halt']:
            w = plan['weights']
            new_names = [s for s, x in w.items() if x > WEIGHT_SUPPORT and s not in st['pos']]
            # l4HasTargetBuyGap: a held name is an add only when its target value exceeds the holding by a tradable amount
            adds = [s for s, x in w.items() if args.held_add and s in st['pos'] and x > WEIGHT_SUPPORT
                    and np.isfinite(O[symi[s], t])
                    and min(x, plan['name_cap']) * plan['nav'] - st['pos'][s]['shares'] * float(O[symi[s], t]) >= MIN_POS_VALUE]
            if new_names or adds:
                for s in list(st['pos']):
                    if s in plan['locked'] or s not in w: continue
                    px = O[symi[s], t]
                    if not np.isfinite(px): continue
                    shares = st['pos'][s]['shares']
                    desired = 0 if w[s] == 0 else math.floor(plan['nav'] * w[s] / px)
                    red = max(0, shares - desired)
                    if red > 0 and (desired == 0 or red * px >= MIN_POS_VALUE):
                        if desired == 0: sell(st, s, float(px), 'l4_target', t, trades)
                        else:
                            p = st['pos'][s]; v = red * px; cost = max(MIN_COMM, v * FEE) + v * TAX
                            st['cash'] += v - cost; frac = red / shares
                            st['sells'].append({'reason': 'l4_reduce', 'pnl': v - cost - p['basis'] * frac, 't': t})
                            p['basis'] *= 1 - frac; p['shares'] -= red
            daily = DAILY_BUY
            # l4TargetExecutionDecision: buy headroom is min(plan cap, today's E); the locked floor never adds headroom
            for s in sorted(new_names + [s for s in adds if s in st['pos']], key=lambda s: -w[s]):
                px = O[symi[s], t]
                held_now = s in st['pos']
                if not np.isfinite(px): continue
                if not held_now and len([1 for p in st['pos'].values() if p['shares'] > 0]) >= MAX_POS: continue
                val = lambda q, x: q['shares'] * (float(O[symi[x], t]) if np.isfinite(O[symi[x], t]) else q['last'])
                invested = sum(val(q, x) for x, q in st['pos'].items())
                current = val(st['pos'][s], s) if held_now else 0.
                target_value = max(0., min(w[s], plan['name_cap']) * plan['nav'] - current)
                group_rem = [gr['cap'] * plan['nav'] - sum(val(q, x) for x, q in st['pos'].items() if x in gr['symbols'])
                             for gr in plan['groups'].values() if s in gr['symbols']]
                budget = max(0., min([*group_rem, target_value, min(plan['exposure_cap'], plan['lim']['E']) * plan['nav'] - invested, daily,
                                      st['cash'] / (1 + FEE), st['cash'] - MIN_COMM]))
                if budget < MIN_POS_VALUE: continue          # paperEntryTasks.ts: the budget, not the fill, owns the minimum
                q = lot_shares(budget, float(px))
                if q <= 0: continue
                v = q * px; cost = max(MIN_COMM, v * FEE)
                st['cash'] -= v + cost; daily -= v; bought += v
                if held_now:   # top-up: weighted entry price, the holding period keeps the first entry
                    p = st['pos'][s]; p['entry_px'] = (p['entry_px'] * p['shares'] + v) / (p['shares'] + q)
                    p['shares'] += q; p['basis'] += v + cost
                else:
                    st['pos'][s] = {'shares': q, 'entry_t': t, 'entry_px': float(px), 'basis': v + cost, 'last': float(px),
                                    'ehat': ehat.get((s, sessions[t - 1]))}
        for s in list(st['pos']):
            p = st['pos'][s]; i = symi[s]; stop = p['entry_px'] * (1 + RULE['stop'])
            if np.isfinite(L[i, t]) and L[i, t] <= stop:
                px = stop if t == p['entry_t'] or not np.isfinite(O[i, t]) else min(float(O[i, t]), stop)
                sell(st, s, px, 'hard_stop', t, trades)
        for s in list(st['pos']):
            p = st['pos'][s]
            if t - p['entry_t'] >= RULE['max_hold'] and np.isfinite(C[symi[s], t]): sell(st, s, float(C[symi[s], t]), 'time', t, trades)
        for s, p in st['pos'].items():
            if np.isfinite(C[symi[s], t]): p['last'] = float(C[symi[s], t]); p['high'] = max(p.get('high', p['entry_px']), p['last'])
        nav = st['cash'] + sum(p['shares'] * p['last'] for p in st['pos'].values())
        st['snaps'].append(nav)
        nav_path.append((d, nav, len(st['pos']), 1 - st['cash'] / nav, bought / nav))
        if d in pool and d in signal_days and signal_days.index(d) >= skip_first:
            t0 = time.time()
            try:
                plans[t] = pl = plan_for(d, t, st, opb_arm)
                plan_log.append({'date': d, 'exec': sessions[t + 1], 'seconds': round(time.time() - t0, 2),
                                 'exposure_cap': pl['exposure_cap'], 'name_cap': pl['name_cap'], 'lim': pl['lim'],
                                 'sum_w': float(sum(x for x in pl['weights'].values() if x > WEIGHT_SUPPORT)),
                                 'targets': {s: round(x, 4) for s, x in pl['weights'].items() if x > WEIGHT_SUPPORT}})
            except ValueError as e:
                if not str(e).startswith('l4_'): raise
                st['no_plan'] = st.get('no_plan', 0) + 1
                plan_log.append({'date': d, 'seconds': round(time.time() - t0, 2), 'error': str(e)})
        for s, p in st['pos'].items():
            e = ehat.get((s, d))
            if e is not None and e <= 0: p['pending'] = 'decay'
        if not st['pos'] and t > tix[signal_days[-1]]: break
    return trades, nav_path, plan_log, st

def summary(trades, nav_path, plan_log, st):
    navs = np.array([x[1] for x in nav_path]); peak = np.maximum.accumulate(navs)
    r = navs[1:] / navs[:-1] - 1
    reasons = {}
    for x in trades: reasons[x['reason']] = reasons.get(x['reason'], 0) + 1
    ok = [p for p in plan_log if 'error' not in p]
    return {'final_return': navs[-1] / NAV0 - 1, 'mdd': float(((navs - peak) / peak).min()),
            'vol_ann': float(r.std() * math.sqrt(252)), 'sharpe': float(r.mean() / r.std() * math.sqrt(252)) if r.std() > 0 else None,
            'avg_exposure': float(np.mean([x[3] for x in nav_path])),
            'avg_exposure_cap': float(np.mean([p['exposure_cap'] for p in ok])) if ok else None,
            'avg_plan_sum_w': float(np.mean([p['sum_w'] for p in ok])) if ok else None,
            'avg_target_exposure': float(np.mean([p['lim']['target'] for p in ok])) if ok else None,
            'trades': len(trades), 'win_rate': float(np.mean([x['pnl'] > 0 for x in trades])) if trades else None,
            'avg_hold': float(np.mean([x['hold'] for x in trades])) if trades else None, 'exit_reasons': reasons,
            'solver_retries': st.get('retries', 0), 'no_plan_days': st.get('no_plan', 0),
            'missing_layer_days': sorted(set(MISSING_LAYER)), 'sessions': len(nav_path),
            'first': nav_path[0][0], 'last': nav_path[-1][0]}

t0 = time.time()
tr, nav, pl, st = run(args.opb_arm, args.skip_first)
out = {'args': vars(args), 'summary': summary(tr, nav, pl, st), 'seconds': round(time.time() - t0, 1)}
json.dump({'trades': tr, 'nav': nav, 'plans': pl}, open(f'{args.out}/detail.json', 'w'), indent=1, default=float)
json.dump(out, open(f'{args.out}/summary.json', 'w'), indent=1, default=float)
print(json.dumps(out['summary'], default=float))
