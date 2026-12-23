"""Unit and integration tests for CI test-count reporters, shard merge, and base cache (board#146).

Runnable both directly (`python3 ci/test_ci_counts.py`) and via `pytest ci/test_ci_counts.py`.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

CI_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(CI_DIR))

import base_cache  # noqa: E402
import junit_counts  # noqa: E402
import merge_shards  # noqa: E402


SAMPLE_JUNIT_XML = """<?xml version="1.0" encoding="utf-8"?>
<testsuites>
  <testsuite name="pytest" tests="5" errors="1" failures="1" skipped="1">
    <testcase classname="tests.test_a" name="test_pass_1" time="0.01"/>
    <testcase classname="tests.test_a" name="test_pass_2" time="0.02"/>
    <testcase classname="tests.test_a" name="test_fail_1" time="0.03">
      <failure message="boom">AssertionError</failure>
    </testcase>
    <testcase classname="tests.test_a" name="test_skip_1" time="0.00">
      <skipped type="pytest.skip" message="not applicable"/>
    </testcase>
    <testcase classname="tests.test_a" name="test_error_1" time="0.01">
      <error message="fixture error">RuntimeError</error>
    </testcase>
  </testsuite>
</testsuites>
"""


class JunitCountsTests(unittest.TestCase):
    def test_fixed_junit_fixture_counts_executed_4_skipped_1(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            xml_path = Path(td) / 'junit.xml'
            xml_path.write_text(SAMPLE_JUNIT_XML, encoding='utf-8')

            executed, skipped = junit_counts.count_junit_xml(xml_path)
            self.assertEqual((executed, skipped), (4, 1))

            proc = subprocess.run(
                [sys.executable, str(CI_DIR / 'junit_counts.py'), str(xml_path), '--suite', 'service'],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout.strip(), 'service: executed=4 skipped=1')

    def test_failure_plus_teardown_error_on_same_testcase_counted_once(self) -> None:
        xml = """<?xml version="1.0" encoding="utf-8"?>
        <testsuite name="pytest">
          <testcase classname="t" name="both">
            <failure message="body fail"/>
            <error message="teardown error"/>
          </testcase>
          <testcase classname="t" name="xfail_case">
            <skipped type="pytest.xfail" message="expected"/>
          </testcase>
        </testsuite>
        """
        with tempfile.TemporaryDirectory() as td:
            xml_path = Path(td) / 'junit.xml'
            xml_path.write_text(xml, encoding='utf-8')
            self.assertEqual(junit_counts.count_junit_xml(xml_path), (1, 1))

    def test_multiple_xml_and_merge_counts_aggregation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            xml1 = root / 'junit1.xml'
            xml2 = root / 'junit2.xml'
            node_counts = root / 'node-counts.txt'
            xml1.write_text(SAMPLE_JUNIT_XML, encoding='utf-8')  # 4 executed, 1 skipped
            xml2.write_text(
                '<testsuite><testcase classname="c" name="ok"/><testcase classname="c" name="s"><skipped/></testcase></testsuite>',
                encoding='utf-8',
            )  # 1 executed, 1 skipped
            node_counts.write_text('worker: executed=10 skipped=2\n', encoding='utf-8')

            proc = subprocess.run(
                [
                    sys.executable,
                    str(CI_DIR / 'junit_counts.py'),
                    '--suite',
                    'controller-1',
                    str(xml1),
                    str(xml2),
                    '--merge-counts',
                    str(node_counts),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout.strip(), 'controller-1: executed=15 skipped=4')

    def test_invalid_xml_and_unexpected_root_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bad_xml = root / 'bad.xml'
            bad_xml.write_text('<not-closed', encoding='utf-8')
            proc_bad = subprocess.run(
                [sys.executable, str(CI_DIR / 'junit_counts.py'), str(bad_xml)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc_bad.returncode, 0)

            wrong_root = root / 'html.xml'
            wrong_root.write_text('<html><body/></html>', encoding='utf-8')
            proc_wrong = subprocess.run(
                [sys.executable, str(CI_DIR / 'junit_counts.py'), str(wrong_root)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc_wrong.returncode, 0)


class NodeCountsReporterTests(unittest.TestCase):
    @unittest.skipUnless(shutil.which('node'), 'node binary required')
    def test_synthetic_event_stream_counts_leaves_only(self) -> None:
        reporter_url = (CI_DIR / 'node_counts_reporter.mjs').as_uri()
        script = f"""
import counts, {{ countNodeEvents }} from {json.dumps(reporter_url)};

async function* mockStream() {{
  // 2 top-level passes, 1 fail, 1 synthetic test:skip, 1 skip-flagged pass, 1 todo-flagged pass
  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'p1', nesting: 0 }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 'p1', nesting: 0, details: {{ type: 'test' }} }} }};

  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'p2', nesting: 0 }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 'p2', nesting: 0, details: {{ type: 'test' }} }} }};

  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'f1', nesting: 0 }} }};
  yield {{ type: 'test:fail', data: {{ file: 'a.test.mjs', name: 'f1', nesting: 0, details: {{ type: 'test' }} }} }};

  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 's1', nesting: 0 }} }};
  yield {{ type: 'test:skip', data: {{ file: 'a.test.mjs', name: 's1', nesting: 0, details: {{ type: 'test' }} }} }};

  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 's2', nesting: 0 }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 's2', nesting: 0, skip: true, details: {{ type: 'test' }} }} }};

  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 't1', nesting: 0 }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 't1', nesting: 0, todo: true, details: {{ type: 'test' }} }} }};

  // describe() suite node (must NOT be counted) wrapping 1 leaf pass
  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'suite A', nesting: 0 }} }};
  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'nested pass', nesting: 1 }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 'nested pass', nesting: 1, details: {{ type: 'test' }} }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 'suite A', nesting: 0, details: {{ type: 'suite' }} }} }};

  // parent test() with 2 t.test() subtests (parent must NOT be counted; only 2 leaves count)
  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'parent', nesting: 0 }} }};
  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'sub1', nesting: 1 }} }};
  yield {{ type: 'test:pass', data: {{ file: 'a.test.mjs', name: 'sub1', nesting: 1, details: {{ type: 'test' }} }} }};
  yield {{ type: 'test:start', data: {{ file: 'a.test.mjs', name: 'sub2', nesting: 1 }} }};
  yield {{ type: 'test:fail', data: {{ file: 'a.test.mjs', name: 'sub2', nesting: 1, details: {{ type: 'test' }} }} }};
  yield {{ type: 'test:fail', data: {{ file: 'a.test.mjs', name: 'parent', nesting: 0, details: {{ type: 'test' }} }} }};
}}

const res = await countNodeEvents(mockStream());
let line = '';
for await (const chunk of counts(mockStream())) {{ line += chunk; }}
console.log(JSON.stringify({{ res, line }}));
"""
        env = dict(os.environ)
        env['NODE_FAILURE_SUITE'] = 'frontend'
        env.pop('NODE_COUNTS_SUITE', None)
        proc = subprocess.run(
            ['node', '--input-type=module', '-e', script],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payload = json.loads(proc.stdout.strip())
        # Leaves: p1, p2, f1, nested pass, sub1, sub2 => 6 executed; s1, s2, t1 => 3 skipped
        self.assertEqual(payload['res'], {'executed': 6, 'skipped': 3})
        self.assertEqual(payload['line'], 'frontend: executed=6 skipped=3\n')

    @unittest.skipUnless(shutil.which('node'), 'node binary required')
    def test_real_node_test_runner_integration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            test_file = root / 'sample.test.mjs'
            out_file = root / 'counts.txt'
            test_file.write_text(
                """
import { describe, it, test } from 'node:test';
import assert from 'node:assert/strict';

test('pass 1', () => { assert.equal(1, 1); });
test('fail 1', () => { assert.equal(1, 2); });
test.skip('skip 1', () => {});
test('runtime skip', (t) => { t.skip('not now'); });
test.todo('todo 1');

describe('suite wrapper', () => {
  it('inner pass', () => {});
  it.skip('inner skip', () => {});
});

describe.skip('skipped suite', () => {
  it('never runs', () => {});
});

test('parent with subtests', async (t) => {
  await t.test('sub pass', () => {});
  await t.test('sub fail', () => { throw new Error('boom'); });
});
""",
                encoding='utf-8',
            )
            env = dict(os.environ)
            env['NODE_COUNTS_SUITE'] = 'worker'
            # node --test exits 1 because sample.test.mjs has intentional failures; reporter still writes counts.
            subprocess.run(
                [
                    'node',
                    '--test',
                    f'--test-reporter={CI_DIR / "node_counts_reporter.mjs"}',
                    f'--test-reporter-destination={out_file}',
                    str(test_file),
                ],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertTrue(out_file.is_file())
            # Executed leaves: pass 1, fail 1, inner pass, sub pass, sub fail => 5
            # Skipped leaves: skip 1, runtime skip, todo 1, inner skip => 4
            self.assertEqual(out_file.read_text(encoding='utf-8').strip(), 'worker: executed=5 skipped=4')


class MergeShardsAndBaseCacheTests(unittest.TestCase):
    def test_merge_shards_sums_counts_when_all_shards_present(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for k in range(1, 6):
                sdir = root / f'failures-controller-{k}-head'
                sdir.mkdir(parents=True)
                (sdir / 'failures.txt').write_text('', encoding='utf-8')
                (sdir / 'counts.txt').write_text(f'controller-{k}: executed={k * 10} skipped={k}\n', encoding='utf-8')
            merge_shards.merge_shards(root, 5)
            merged = root / 'failures-controller-head' / 'counts.txt'
            self.assertTrue(merged.is_file())
            self.assertEqual(merged.read_text(encoding='utf-8').strip(), 'controller: executed=150 skipped=15')

    def test_merge_shards_omits_counts_and_cleans_stale_when_one_shard_missing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            stale_dir = root / 'failures-controller-head'
            stale_dir.mkdir(parents=True)
            (stale_dir / 'counts.txt').write_text('controller: executed=999 skipped=0\n', encoding='utf-8')
            for k in range(1, 6):
                sdir = root / f'failures-controller-{k}-head'
                sdir.mkdir(parents=True)
                (sdir / 'failures.txt').write_text('', encoding='utf-8')
                if k != 4:
                    (sdir / 'counts.txt').write_text(f'controller-{k}: executed=10 skipped=0\n', encoding='utf-8')
            merge_shards.merge_shards(root, 5)
            self.assertTrue((stale_dir / 'failures.txt').is_file())
            self.assertFalse((stale_dir / 'counts.txt').exists())

    def test_base_cache_packs_counts_and_aborts_cleanly_on_infra_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / 'artifacts'
            out = Path(td) / 'cache'
            for suite, counts_line in (
                ('worker', 'worker: executed=100 skipped=1\n'),
                ('controller-1', 'controller-1: executed=50 skipped=0\n'),
                ('hygiene', None),
            ):
                sdir = root / f'failures-{suite}-head'
                sdir.mkdir(parents=True)
                (sdir / 'failures.txt').write_text('', encoding='utf-8')
                if counts_line is not None:
                    (sdir / 'counts.txt').write_text(counts_line, encoding='utf-8')

            base_cache.main([str(root), str(out), 'worker', 'controller-1', 'hygiene'])
            self.assertEqual((out / 'counts-worker.txt').read_text(encoding='utf-8'), 'worker: executed=100 skipped=1\n')
            self.assertEqual(
                (out / 'counts-controller-1.txt').read_text(encoding='utf-8'),
                'controller-1: executed=50 skipped=0\n',
            )
            self.assertFalse((out / 'counts-hygiene.txt').exists())

            # Infra failure in one suite must prevent writing anything (neither failures nor counts).
            out_infra = Path(td) / 'cache-infra'
            (root / 'failures-worker-head' / 'failures.txt').write_text('worker: npm ci\n', encoding='utf-8')
            base_cache.main([str(root), str(out_infra), 'worker', 'controller-1', 'hygiene'])
            self.assertFalse(out_infra.exists())


if __name__ == '__main__':
    unittest.main()
