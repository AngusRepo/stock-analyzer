param(
  [switch]$SkipFrontendBuild,
  [switch]$SkipBugHunter,
  [switch]$RuntimeSecretAudit,
  [int]$BugHunterMaxAgeHours = 48,
  [switch]$LiveSmoke,
  [string]$ApiBase = $env:STOCKVISION_API_BASE,
  [string]$AuthToken = $env:STOCKVISION_AUTH_TOKEN
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot

$ControllerPython = $env:NAV_TEST_PYTHON
if (-not $ControllerPython) {
  $ControllerPython = Join-Path $Root 'ml-controller\.venv\Scripts\python.exe'
  if (-not (Test-Path $ControllerPython)) {
    $ControllerPython = Join-Path $Root 'ml-service\.venv\Scripts\python.exe'
  }
}
if (-not (Test-Path $ControllerPython)) {
  throw "controller python not found; install controller requirements or set NAV_TEST_PYTHON"
}
$env:NAV_TEST_PYTHON = (Resolve-Path -LiteralPath $ControllerPython).Path
$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
$env:PYTHONPATH = (Join-Path $Root 'ml-controller') + [IO.Path]::PathSeparator + (Join-Path $Root 'ml-service')

$GateFailures = @()

Write-Host '[P9 gate] worker type-check'
Push-Location (Join-Path $Root 'worker')
npm run type-check
if ($LASTEXITCODE -ne 0) {
  Write-Warning '[P9 gate] worker type-check failed; continuing remaining P9 checks'
  $GateFailures += 'worker type-check failed'
}

Write-Host '[P9 gate] worker contract tests'
$WorkerTestSources = @(Get-ChildItem -Path (Join-Path (Get-Location) 'src\lib') -Filter '*.test.ts' |
  Sort-Object Name |
  ForEach-Object { "src/lib/$($_.Name)" })
# Routes, node-runner, monitoring Worker, and repo tools tests share this package: same list as ci/run_suite.sh.
foreach ($subDir in @('src\routes', 'src\node-runner')) {
  $fullSub = Join-Path (Get-Location) $subDir
  if (Test-Path -LiteralPath $fullSub) {
    $relPrefix = $subDir.Replace('\', '/')
    $WorkerTestSources += @(Get-ChildItem -Path $fullSub -Filter '*.test.ts' |
      Sort-Object Name |
      ForEach-Object { "$relPrefix/$($_.Name)" })
  }
}
$WorkerTestSources += @(Get-ChildItem -Path (Join-Path (Get-Location) 'src\monitoring') -Filter '*.test.ts' -Recurse |
  ForEach-Object { $_.FullName.Substring((Get-Location).Path.Length + 1).Replace('\', '/') } | Sort-Object)
$ToolsDir = Join-Path $Root 'tools'
if (Test-Path -LiteralPath $ToolsDir) {
  $WorkerTestSources += @(Get-ChildItem -Path $ToolsDir -Filter '*.test.ts' |
    Sort-Object Name |
    ForEach-Object { "../tools/$($_.Name)" })
}
# Same runner and concurrency as the Linux ci worker suite (ci/run_suite.sh): one process per test
# file, a file passes when its process exits 0. Batched so the file list stays under the Windows
# command-line limit.
$WorkerTestConcurrency = 4
$WorkerTestBatchSize = 150
$FailureReporter = [System.Uri]::new((Join-Path (Join-Path $Root 'ci') 'node_failures_reporter.mjs')).AbsoluteUri
$FailedWorkerTests = @()
for ($offset = 0; $offset -lt $WorkerTestSources.Count; $offset += $WorkerTestBatchSize) {
  $last = [Math]::Min($offset + $WorkerTestBatchSize, $WorkerTestSources.Count) - 1
  $batch = @($WorkerTestSources[$offset..$last])
  $failureReport = Join-Path ([IO.Path]::GetTempPath()) "p9-worker-failures-$PID-$offset.txt"
  Remove-Item -LiteralPath $failureReport -ErrorAction SilentlyContinue
  node --import tsx --test "--test-concurrency=$WorkerTestConcurrency" --test-timeout=600000 `
    --test-reporter=spec --test-reporter-destination=stdout `
    "--test-reporter=$FailureReporter" "--test-reporter-destination=$failureReport" `
    @batch
  $batchExit = $LASTEXITCODE
  $batchFailures = @()
  if (Test-Path -LiteralPath $failureReport) {
    $batchFailures = @(Get-Content -LiteralPath $failureReport |
      ForEach-Object { if ($_ -match '^worker: (.+?) :: ') { $Matches[1] } } |
      Sort-Object -Unique)
    Remove-Item -LiteralPath $failureReport -ErrorAction SilentlyContinue
  }
  if ($batchExit -ne 0 -and $batchFailures.Count -eq 0) {
    $batchFailures = @("test runner exit $batchExit without a failure report ($($batch[0])..$($batch[-1]))")
  }
  $FailedWorkerTests += $batchFailures
}
if ($FailedWorkerTests.Count -gt 0) {
  $WorkerFailureSummary = "worker contract tests failed ($($FailedWorkerTests.Count)): $($FailedWorkerTests -join ', ')"
  Write-Warning "[P9 gate] $WorkerFailureSummary; continuing to ml-controller contract tests"
  $GateFailures += $WorkerFailureSummary
}
Pop-Location

Write-Host '[P9 gate] ml-controller contract tests'

Push-Location (Join-Path $Root 'ml-controller')
# pytest-xdist spreads the contract tests over the runner's cores; without it they run serially.
$ControllerParallel = @()
& $ControllerPython -c "import importlib.util, sys; sys.exit(0 if importlib.util.find_spec('xdist') else 1)"
if ($LASTEXITCODE -eq 0) { $ControllerParallel = @('-n', 'logical', '--dist', 'worksteal') }
& $ControllerPython -m pytest @ControllerParallel tests\test_verify_pipeline_graph.py tests\test_no_tests_package_imports.py tests\test_p6_emerging_ml_contract.py tests\test_p7_model_upgrade_research_track.py tests\test_p8_adaptive_meta_contract.py tests\test_market_segment_policy.py tests\test_model_ic_tracker.py tests\test_train_serve_parity_contract.py tests\test_sector_flow_proxy.py tests\test_pipeline_callback_contract.py tests\test_retrain_followup_telemetry.py tests\test_oof_compute_wait.py tests\test_oof_materialize_job_contract.py tests\test_nav_opb_daily_primary.py tests\test_nav_daily_adoption.py tests\test_walk_forward_active8_contract.py tests\test_active8_paper_admission.py tests\test_paired_native_registration.py tests\test_paired_nav_execution_environment.py tests\test_native_storage_equivalence.py tests\test_nav_gcs_transport.py tests\test_nav_io_scope.py tests\test_nav_display_shared_cold_scope.py tests\test_strategy_nav_read_model.py tests\test_daily_nav_read_receipt.py tests\test_paired_native_prestart.py tests\test_paper_native_tick_route.py tests\test_paired_nav_strategy_bundle.py tests\test_d1_domain_client.py tests\test_research_validation.py tests\test_research_study_capture.py tests\test_research_canonical_bundle_view.py tests\test_retention_history.py tests\test_research_search_validation.py tests\test_promotion_service.py tests\test_alpha_evidence_runner.py tests\test_parameter_candidate_validation_chain.py tests\test_promotion_risk_domains.py tests\test_allocator_forecast_archive.py tests\test_allocator_ev_fusion_artifact_builder.py -q
if ($LASTEXITCODE -ne 0) {
  Write-Warning '[P9 gate] ml-controller contract tests failed; continuing remaining P9 checks'
  $GateFailures += 'ml-controller contract tests failed'
}
& $ControllerPython -m pytest tests\test_weekly_source_preflight.py tests\test_weekly_evidence_service.py tests\test_weekly_job_closure.py tests\test_backtest_corporate_accounting.py tests\test_backtest_snapshot_loader.py -q
if ($LASTEXITCODE -ne 0) {
  Write-Warning '[P9 gate] weekly source preflight tests failed; continuing remaining P9 checks'
  $GateFailures += 'weekly source preflight tests failed'
}
Pop-Location

if (-not $SkipFrontendBuild) {
  Write-Host '[P9 gate] frontend build'
  Push-Location (Join-Path $Root 'frontend')
  npm run build
  if ($LASTEXITCODE -ne 0) {
    Write-Warning '[P9 gate] frontend build failed; continuing remaining P9 checks'
    $GateFailures += 'frontend build failed'
  }
  Pop-Location
}

Write-Host '[P9 gate] diff hygiene'
Push-Location $Root
git diff --check
if ($LASTEXITCODE -ne 0) { $GateFailures += 'git diff --check failed' }
Pop-Location

Write-Host '[P9 gate] P12 secret scan'
try {
  & (Join-Path $PSScriptRoot 'p12_secret_scan.ps1') -Root $Root
  if ($LASTEXITCODE -ne 0) { $GateFailures += 'P12 secret scan failed' }
} catch {
  $GateFailures += "P12 secret scan failed: $($_.Exception.Message)"
}

if ($RuntimeSecretAudit) {
  Write-Host '[P9 gate] Cloud Run runtime secret audit'
  try {
    & (Join-Path $PSScriptRoot 'audit_cloudrun_secret_bindings.ps1')
    if ($LASTEXITCODE -ne 0) { $GateFailures += 'Cloud Run runtime secret audit failed' }
  } catch {
    $GateFailures += "Cloud Run runtime secret audit failed: $($_.Exception.Message)"
  }
}

Write-Host '[P9 gate] Bug Hunter CPD gate'
try {
  & (Join-Path $PSScriptRoot 'bug_hunter_cpd_gate.ps1') -Root $Root -MaxAgeHours $BugHunterMaxAgeHours -Skip:$SkipBugHunter
  if ($LASTEXITCODE -ne 0) { $GateFailures += 'Bug Hunter CPD gate failed' }
} catch {
  $GateFailures += "Bug Hunter CPD gate failed: $($_.Exception.Message)"
}

if ($GateFailures.Count -gt 0) {
  throw "P9 gate failed ($($GateFailures.Count) stage(s)): $($GateFailures -join '; ')"
}

if ($LiveSmoke) {
  Write-Host '[P9 gate] live smoke'
  if (-not $ApiBase) { throw 'LiveSmoke requires -ApiBase or STOCKVISION_API_BASE' }
  if (-not $AuthToken) { throw 'LiveSmoke requires -AuthToken or STOCKVISION_AUTH_TOKEN' }

  $Base = $ApiBase.TrimEnd('/')
  $Health = Invoke-RestMethod -Method GET -Uri "$Base/api/health"
  if ($Health.status -ne 'ok') {
    throw "worker health failed: $($Health | ConvertTo-Json -Compress)"
  }

  $Headers = @{ Authorization = "Bearer $AuthToken" }
  $Gate = Invoke-RestMethod -Method GET -Uri "$Base/api/admin/gate/predeploy?live=1" -Headers $Headers
  if ($Gate.decision -eq 'BLOCK') {
    throw "live predeploy gate blocked: $($Gate | ConvertTo-Json -Compress -Depth 6)"
  }
  Write-Host "[P9 gate] live smoke passed decision=$($Gate.decision) status=$($Gate.status)"
}

Write-Host '[P9 gate] local checks passed'
