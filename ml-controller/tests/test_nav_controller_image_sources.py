"""Build-input ordering and Worker dependency cleanup, not a claim that a Docker image was built or deployed."""
from pathlib import Path


def _dockerfile_instructions(text: str) -> list[str]:
    instructions, current = [], ''
    for line in text.splitlines():
        stripped = line.strip()
        if not current and (not stripped or stripped.startswith('#')):
            continue
        if stripped.endswith('\\'):
            current += stripped[:-1] + ' '
            continue
        instructions.append(' '.join((current + stripped).split()))
        current = ''
    assert not current, 'unterminated Dockerfile line continuation'
    return instructions


def test_both_nav_shared_sources_exist_before_worker_compilation():
    root = Path(__file__).parents[2]
    dockerfile = (root / 'Dockerfile').read_text(encoding='utf-8')
    compile_at = dockerfile.index('npx tsc -p tsconfig.json')
    for name in ('paired_nav_review_policy.json', 'opb_nav_serving_source.json', 'paired_nav_transport_policy.json'):
        source = 'ml-controller/services/' + name
        assert (root / source).is_file()
        assert dockerfile.index(f'COPY {source} /app/{source}') < compile_at
    assert "require('/app/worker-dist/src/lib/opbNavPublication.js')" in dockerfile
    assert dockerfile.index('COPY ml-controller/ /app/') > compile_at


def test_worker_npm_ci_cleans_node_modules_and_src_in_same_run():
    root = Path(__file__).parents[2]
    dockerfile = (root / 'Dockerfile').read_text(encoding='utf-8')
    instructions = _dockerfile_instructions(dockerfile)

    npm_ci_runs = [inst for inst in instructions if inst.startswith('RUN ') and 'npm ci' in inst]
    assert len(npm_ci_runs) == 1, f'expected exactly one RUN with npm ci, got {len(npm_ci_runs)}'
    run = npm_ci_runs[0]
    assert run != 'RUN cd /app/worker && npm ci'
    assert 'npx tsc -p tsconfig.json' in run
    assert 'npx esbuild src/node-runner/nativePaperJobMain.ts' in run
    assert 'npx esbuild src/node-runner/atomicPopulationJobMain.ts' in run
    assert run.endswith('&& rm -rf /app/worker/node_modules /app/worker/src /root/.npm')
    assert dockerfile.index('COPY worker/ /app/worker/') < dockerfile.index('npm ci')
    assert 'COPY worker/migration_strategy_mining_ledger_2026_06_18.sql /app/worker/migration_strategy_mining_ledger_2026_06_18.sql' in dockerfile
