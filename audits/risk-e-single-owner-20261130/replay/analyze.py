# 彙整 out/*/summary.json：各系列 5 個起始日位移的報酬、MDD、平均持倉、無計畫日、de-risk 次數
import json, glob, os, statistics as st
rows = {}
for f in glob.glob('out/*/summary.json'):
    name = os.path.basename(os.path.dirname(f)); ser, k = name.rsplit('_k', 1)
    rows.setdefault(ser, {})[int(k)] = json.load(open(f))['summary']
base = rows.get('P', {})
for ser in ['P', 'A', 'Af', 'AfE', 'AfEany']:
    r = rows.get(ser, {}); ks = sorted(r)
    if not ks: continue
    ret = [r[k]['final_return'] * 100 for k in ks]; mdd = [r[k]['mdd'] * 100 for k in ks]
    exp = [r[k]['avg_exposure'] * 100 for k in ks]; np_ = [r[k]['no_plan_days'] for k in ks]
    der = [r[k]['exit_reasons'].get('derisk', 0) for k in ks]; tr = [r[k]['trades'] for k in ks]
    diff = [ret[i] - base[k]['final_return'] * 100 for i, k in enumerate(ks) if k in base]
    print(f"{ser:7s} n={len(ks)} ret {' '.join(f'{x:+.2f}' for x in ret)} avg {st.mean(ret):+.2f} | vsP avg {st.mean(diff):+.2f} win {sum(d>0 for d in diff)}/{len(diff)}"
          f" | MDD avg {st.mean(mdd):.2f} worst {min(mdd):.2f} | hold {st.mean(exp):.1f}% | noplan {np_} | derisk {der} | trades {tr}")
