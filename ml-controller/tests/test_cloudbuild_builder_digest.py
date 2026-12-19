"""Lock Cloud Build docker builder image digests in root cloudbuild.*.yaml recipes (board#775)."""
from pathlib import Path
import re

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
PINNED_CLOUD_BUILD_DOCKER_BUILDER = (
    'gcr.io/cloud-builders/docker@sha256:4af50b51722e82fc3455448de14935a8d9086d4df84260c51cc9ff98f3b4f72d'
)
DIGEST_BUILDER_RE = re.compile(r'^gcr\.io/cloud-builders/docker@sha256:[0-9a-f]{64}$')
EXPECTED_CLOUDBUILD_RECIPES = (
    'cloudbuild.execution-gateway.yaml',
    'cloudbuild.shioaji-proxy.yaml',
    'cloudbuild.shioaji-research.yaml',
)


def test_all_root_cloudbuild_recipes_are_covered():
    actual = sorted(p.name for p in ROOT.glob('cloudbuild*.yaml'))
    assert actual == sorted(EXPECTED_CLOUDBUILD_RECIPES)


@pytest.mark.parametrize('recipe', EXPECTED_CLOUDBUILD_RECIPES)
def test_cloudbuild_recipe_steps_are_pinned_by_exact_digest(recipe):
    text = (ROOT / recipe).read_text(encoding='utf-8')
    config = yaml.safe_load(text)
    steps = config.get('steps') or []
    assert len(steps) >= 2, f'{recipe} must define require-commit and build steps'
    for step in steps:
        name = step.get('name', '')
        assert DIGEST_BUILDER_RE.fullmatch(name), f'{recipe} step {step.get("id")!r} not digest-pinned: {name!r}'
        assert name == PINNED_CLOUD_BUILD_DOCKER_BUILDER, (
            f'{recipe} step {step.get("id")!r} digest mismatch: {name!r} != {PINNED_CLOUD_BUILD_DOCKER_BUILDER!r}'
        )

    # No non-comment line may reference an unpinned cloud-builders/docker image or floating tag.
    code_lines = [line for line in text.splitlines() if not line.lstrip().startswith('#')]
    refs = re.findall(r'gcr\.io/cloud-builders/docker[^\s\'"]*', '\n'.join(code_lines))
    assert len(refs) == len(steps)
    assert all(ref == PINNED_CLOUD_BUILD_DOCKER_BUILDER for ref in refs)

    # Provenance comment documents the prod Cloud Build results.buildStepImages verification.
    comment_lines = '\n'.join(line for line in text.splitlines() if line.lstrip().startswith('#'))
    assert 'results.buildStepImages' in comment_lines


def test_all_cloudbuild_recipes_share_the_same_builder_digest():
    seen = set()
    for recipe in EXPECTED_CLOUDBUILD_RECIPES:
        config = yaml.safe_load((ROOT / recipe).read_text(encoding='utf-8'))
        for step in config['steps']:
            seen.add(step['name'])
    assert seen == {PINNED_CLOUD_BUILD_DOCKER_BUILDER}
