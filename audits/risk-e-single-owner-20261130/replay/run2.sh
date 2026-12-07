#!/usr/bin/env bash
# 第二輪：de-risk 目標改用 halt 前的 E，blocked 日不賣；只重跑 AfE／AfEany
set -e
cd "$(dirname "$0")"
SRC=/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/audits/risk-cap-utilization-20261130
PY=/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-star/bin/python
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1
FULL="--held-add 1 --lots odd --p5 guard --layers $SRC/inputs/market_layers.json --merge A --locked-floor 1 --derisk-target E"
jobs=()
for k in 0 1 2 3 4; do
  jobs+=("out/AfE_k${k} ${FULL} --skip-first ${k}")
  jobs+=("out/AfEany_k${k} ${FULL} --derisk-trigger any --skip-first ${k}")
done
export PY
printf '%s\n' "${jobs[@]}" | xargs -P 6 -L 1 sh -c 'mkdir -p "$1"; "$PY" -W ignore replay_e.py "$@" > "$1.log" 2>&1 || echo "FAIL $*"' _
echo "done ${#jobs[@]}"
