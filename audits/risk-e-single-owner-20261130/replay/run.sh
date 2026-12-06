#!/usr/bin/env bash
# RISK-E-SINGLE-OWNER 補充重播：本機唯讀，只寫 out/。基底 = 第 2 階段 replay_risk.py（out_replay2 同一份程式）
set -e
cd "$(dirname "$0")"
SRC=/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/audits/risk-cap-utilization-20261130
PY=/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-star/bin/python
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1
mkdir -p out
FULL="--held-add 1 --lots odd --p5 guard --layers $SRC/inputs/market_layers.json"
jobs=()
for k in 0 1 2 3 4; do
  jobs+=("out/P_k${k} --layers $SRC/inputs/market_layers.json --skip-first ${k}")
  jobs+=("out/A_k${k} ${FULL} --merge A --skip-first ${k}")
  jobs+=("out/Af_k${k} ${FULL} --merge A --locked-floor 1 --skip-first ${k}")
  jobs+=("out/AfE_k${k} ${FULL} --merge A --locked-floor 1 --derisk-target E --skip-first ${k}")
  jobs+=("out/AfEany_k${k} ${FULL} --merge A --locked-floor 1 --derisk-target E --derisk-trigger any --skip-first ${k}")
done
export PY
printf '%s\n' "${jobs[@]}" | xargs -P 6 -L 1 sh -c 'mkdir -p "$1"; "$PY" -W ignore replay_e.py "$@" > "$1.log" 2>&1 || echo "FAIL $*"' _
echo "done ${#jobs[@]}"
