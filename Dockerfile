# Root Dockerfile for the ml-controller Cloud Run Service and controller Jobs.
# The build context remains the repository root because the screener Job shares
# Worker sources and selected data contracts with the controller image.
#
# Modal application sources are intentionally excluded. Online serving may call
# already-deployed Modal functions, but it must not contain a deployment control
# plane or the source bundle needed to publish a new Modal application.

# Pinned by digest (Python 3.11.17, as the live image); move it in a PR, with constraints.txt.
FROM python:3.11-slim@sha256:b7a9e5f6a93d6d4a31f129bbd4bdee69efccb6ded0fb230d78aafaf37af98377

WORKDIR /app

# System dependencies for the Worker-backed screener Job runtime.
# Guard Node major version (not Debian patch pin) and record resolved versions as build receipt.
ARG NODE_MAJOR=20
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    nodejs \
    npm \
    && node_v="$(node --version)" && npm_v="$(npm --version)" \
    && case "$node_v" in "v${NODE_MAJOR}."*) ;; *) echo "node major mismatch: ${node_v} (want v${NODE_MAJOR})" >&2; exit 1;; esac \
    && printf '{"node":"%s","npm":"%s","nodejs_deb":"%s"}\n' "$node_v" "$npm_v" "$(dpkg-query -W -f='${Version}' nodejs)" > /app/runtime-versions.json \
    && cat /app/runtime-versions.json \
    && rm -rf /var/lib/apt/lists/*

# Python deps (ml-controller only; ml-service deps live on Modal cloud).
COPY ml-controller/requirements.txt ml-controller/constraints.txt ./
RUN pip install --no-cache-dir --timeout 120 --retries 10 -r requirements.txt -c constraints.txt
RUN python -c "import numpy; import pyarrow; from finlab import data; import pandas as pd; import polars as pl; assert pl.from_pandas(pd.DataFrame({'probe': [1]})).to_dicts() == [{'probe': 1}]"

# Worker screener job runtime. The Cloud Run Job compiles and runs the same
# TypeScript screener code with D1/KV REST adapters instead of Worker bindings.
RUN mkdir -p /app/worker /app/schemas /app/infra /app/scripts/cloudsql
COPY scripts/cloudsql/d1_commit_outcome_rules.json /app/scripts/cloudsql/d1_commit_outcome_rules.json
COPY schemas/expected-return-contracts-v1.json /app/schemas/expected-return-contracts-v1.json
# ROSTER-PREP-60 owner: the screener (worker-dist) and controller services read the same file.
COPY schemas/price-history-eligibility-v1.json /app/schemas/price-history-eligibility-v1.json
COPY infra/gcp-scheduler-jobs.json /app/infra/gcp-scheduler-jobs.json
COPY worker/ /app/worker/
RUN mkdir -p /app/data
COPY data/finlab_source_contract.json /app/data/finlab_source_contract.json
COPY ml-controller/services/paired_nav_review_policy.json /app/ml-controller/services/paired_nav_review_policy.json
COPY ml-controller/services/paired_nav_transport_policy.json /app/ml-controller/services/paired_nav_transport_policy.json
COPY ml-controller/services/opb_nav_serving_source.json /app/ml-controller/services/opb_nav_serving_source.json
# Install Worker deps, compile screener/runner JS, seal the exact native and atomic
# execution dependency graphs into fingerprintable bundles (private stdio host only,
# never production REST bindings), smoke-test the side-effect-free library graph, and
# delete devDependencies and raw TypeScript sources in the same layer so node_modules
# never enters the final image. Preserve the source-root depth used by runtime JSON
# imports; runner entrypoints are intentionally not imported because they execute jobs
# at module load.
RUN cd /app/worker \
    && npm ci \
    && npx tsc -p tsconfig.json --noEmit false --rootDir src --outDir /app/worker-dist/src --module commonjs --moduleResolution node --ignoreDeprecations 6.0 \
    && npx esbuild src/node-runner/nativePaperJobMain.ts --bundle --platform=node --format=cjs --outfile=/app/worker-dist/native-paper.cjs \
    && npx esbuild src/node-runner/atomicPopulationJobMain.ts --bundle --platform=node --format=cjs --outfile=/app/worker-dist/atomic-population.cjs \
    && node -e "require('/app/worker-dist/src/lib/evidenceContracts.js'); require('/app/worker-dist/src/lib/finlabSourceContract.js'); require('/app/worker-dist/src/lib/schedulerExecutionTickets.js'); require('/app/worker-dist/src/lib/marketScreener.js'); require('/app/worker-dist/src/lib/s12ResearchStructureSnapshots.js'); require('/app/worker-dist/src/lib/pairedNavPromotionEvidence.js'); require('/app/worker-dist/src/lib/opbNavPublication.js')" \
    && rm -rf /app/worker/node_modules /app/worker/src /root/.npm

# Application source.
COPY ml-controller/ /app/
# Exercise the default image path without a local test override.
RUN node /app/scripts/training_indicators.cjs --check
RUN test -f /app/scripts/repair_active8_source_and_evaluation.py
RUN python -c "from scripts.repair_native_prestart import run"
# image.yml builds with NATIVE_IDENTITY_ASSERT=0 so a commit that awaits its re-pin still runs every
# later step; the ci gate and the native-identity check report the mismatch instead. Cloud Build
# passes only BUILDKIT_INLINE_CACHE=1, never NATIVE_IDENTITY_ASSERT (tools/release/release_build.py),
# so every production image asserts.
ARG NATIVE_IDENTITY_ASSERT=1
RUN if [ "$NATIVE_IDENTITY_ASSERT" = 0 ]; then echo 'native identity assertion skipped (CI build)'; else python -c "import json; from pathlib import Path; from services.native_paper_sandbox import native_execution_identity; declared=json.loads(Path('/app/services/native_execution_behavior_release.json').read_text()); actual=native_execution_identity(); assert actual == declared['execution_owner_version'], 'native_release_owner_mismatch:' + actual"; fi
RUN python -c "from scripts.l4_distribution_refresh_job import execute, training_recipe_signature; training_recipe_signature()"
# The Saturday corporate-history job (dataset-snapshot-export, corporate_history_weekly mode) runs these scripts.
RUN python -c "import scripts.compile_corporate_history, scripts.fetch_corporate_history_sources, scripts.estimate_corporate_exclusion_share, scripts.export_corporate_history_snapshot; from services.corporate_history_weekly import PIN_PATH; assert PIN_PATH.is_file(), PIN_PATH"
# The monthly GCS prep retention job (dataset-snapshot-export, gcs_prep_retention_monthly mode) runs these modules.
RUN python -c "import scripts.gcs_prep_retention, services.gcs_prep_retention_monthly"
RUN mkdir -p /app/data/finlab_research
COPY data/finlab_research/dagster_asset_graph.json /app/data/finlab_research/dagster_asset_graph.json
RUN mkdir -p /app/data/feature_registry /app/output/feature_universe_triage /app/worker/domain-schemas /app/scripts/cloudsql
COPY data/feature_registry/*.json /app/data/feature_registry/
COPY output/feature_universe_triage/feature_registry_local_closure_20260617.json /app/output/feature_universe_triage/feature_registry_local_closure_20260617.json
COPY output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv /app/output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv
COPY worker/migration_strategy_mining_ledger_2026_06_18.sql /app/worker/migration_strategy_mining_ledger_2026_06_18.sql
COPY worker/domain-schemas/learning.sql /app/worker/domain-schemas/learning.sql
COPY scripts/cloudsql/learning_writer_inventory.json /app/scripts/cloudsql/learning_writer_inventory.json
COPY scripts/cloudsql/catchup_keyrange_overrides.json /app/scripts/cloudsql/catchup_keyrange_overrides.json
RUN mkdir -p /app/tools
COPY tools/finlab_v4_remote_backfill.py /app/tools/finlab_v4_remote_backfill.py
COPY tools/finlab_macro_context_snapshot.py /app/tools/finlab_macro_context_snapshot.py
COPY tools/materialize_external_evidence_once.py /app/tools/materialize_external_evidence_once.py
COPY tools/external_evidence_v4_local_packet.py /app/tools/external_evidence_v4_local_packet.py
COPY tools/finlab_alpha_miner_bakeoff.py /app/tools/finlab_alpha_miner_bakeoff.py
COPY tools/finlab_alphabuilders_factor_backtest.py /app/tools/finlab_alphabuilders_factor_backtest.py
COPY tools/finlab_strategy_spec_backtest.py /app/tools/finlab_strategy_spec_backtest.py
COPY tools/feature_strategy_overlap_numeric.py /app/tools/feature_strategy_overlap_numeric.py
COPY tools/repair_finlab_taxonomy_owner.py /app/tools/repair_finlab_taxonomy_owner.py
COPY tools/application_job_inventory.py /app/tools/application_job_inventory.py

ENV PORT=8080
EXPOSE 8080

# uvicorn single worker (Cloud Run scales horizontally).
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080", "--log-level", "info"]
