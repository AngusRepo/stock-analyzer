param(
  [string]$ManifestPath = (Join-Path $PSScriptRoot "..\infra\gcp-runtime-scaling.json"),
  [switch]$DryRun,
  [switch]$Apply
)

$ErrorActionPreference = "Stop"
if ($Apply -eq $DryRun) {
  throw "Specify exactly one of -DryRun or -Apply"
}

$manifest = Get-Content -Raw $ManifestPath | ConvertFrom-Json
$project = [string]$manifest.project_id
$region = [string]$manifest.region
$timezone = [string]$manifest.timezone
$serviceAccount = [string]$manifest.scaler_service_account
$repository = [string]$manifest.artifact_registry_repository
# Pinned for reproducible jobs. The floating :slim tag dropped the system python3
# on 2026-11-04 (592.0.0), so scaler scripts never call python3 from PATH: they run
# the interpreter gcloud itself reports (the SDK's bundled Python on these images).
# Scaler scripts may only call bash builtins, date, base64 and gcloud.
$image = "gcr.io/google.com/cloudsdktool/cloud-sdk@sha256:b38f2881552c3054d140c8eeb4ad88bdc0eb4deeeb38507c5dac1403adc3ee64"

function Invoke-Gcloud([string[]]$Arguments) {
  $displayArguments = @($Arguments | ForEach-Object {
    if ($_ -like '--set-env-vars=SCALER_SCRIPT_B64=*') { '--set-env-vars=SCALER_SCRIPT_B64=<redacted>' } else { $_ }
  })
  Write-Host ("gcloud " + ($displayArguments -join " "))
  if (-not $Apply) { return }
  $gcloudOutput = & gcloud @Arguments 2>&1
  $gcloudExitCode = $LASTEXITCODE
  if ($gcloudExitCode -ne 0) {
    throw "gcloud failed ($gcloudExitCode): $($displayArguments -join ' ')"
  }
}

if (-not $repository) {
  throw "artifact_registry_repository is required for scaler image-deploy permission"
}
$scalerMember = "serviceAccount:$serviceAccount"
Invoke-Gcloud @(
  "artifacts", "repositories", "add-iam-policy-binding", $repository,
  "--project=$project", "--location=$region", "--member=$scalerMember",
  "--role=roles/artifactregistry.reader", "--quiet"
)
if ($Apply) {
  $policy = & gcloud artifacts repositories get-iam-policy $repository `
    --project=$project --location=$region --format=json | ConvertFrom-Json
  if ($LASTEXITCODE -ne 0) { throw "failed to verify scaler Artifact Registry IAM" }
  $reader = @($policy.bindings | Where-Object { $_.role -eq "roles/artifactregistry.reader" })
  if (-not ($reader.members -contains $scalerMember)) {
    throw "scaler Artifact Registry reader binding missing after apply: $scalerMember"
  }
}

function New-ScalerScript($job) {
  $desired = [int]$job.desired_min
  $targets = @()
  foreach ($serviceName in $job.services) {
    $policy = $manifest.service_policies.PSObject.Properties[$serviceName].Value
    if (-not [bool]$policy.warm_enabled -and $desired -gt 0) {
      throw "warm-disabled service cannot be in min-1 job: $serviceName"
    }
    $targets += ("{0}:{1}:{2}" -f $serviceName, [int]$policy.max, [string]$policy.cpu_allocation)
  }
  if ($targets.Count -eq 0) { throw "scaler job has no services" }
  $calendar = if ([string]$job.calendar_gate -eq "twse_fail_open_min_1") {
@'
status="$("$gcloud_python" -c 'import datetime,json,urllib.request; now=datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).date(); roc=f"{now.year-1911:03d}{now:%m%d}"; rows=json.load(urllib.request.urlopen("https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule",timeout=5)); valid=isinstance(rows,list) and len(rows)>10 and all(isinstance(r,dict) and "Date" in r for r in rows); print("unknown" if not valid else ("closed" if any(str(r.get("Date","")).strip()==roc for r in rows) else "open"))')" || status="unknown"
case "$status" in
  open) desired=1 ;;
  closed) desired=0 ;;
  *) desired=1; echo "TWSE calendar unavailable; fail-open min=1" >&2 ;;
esac
'@
  } elseif ([string]$job.calendar_gate -eq "first_saturday_only") {
    $firstSaturday = @'
day="$(TZ=Asia/Taipei date +%d)"
if [ "$day" -gt 7 ]; then
  echo "not first Saturday in Asia/Taipei; no scaling mutation"
  exit 0
fi
desired=__DESIRED__
'@
    $firstSaturday.Replace("__DESIRED__", [string]$desired)
  } else {
    "desired=$desired"
  }
  $script = @'
set -euo pipefail
gcloud_python="$(gcloud info --format='value(basic.python_location)')"
if [ -z "$gcloud_python" ] || [ ! -x "$gcloud_python" ]; then
  echo "gcloud interpreter unavailable: ${gcloud_python:-<empty>}" >&2
  exit 1
fi
__CALENDAR__
for target in __TARGETS__; do
  IFS=: read -r service max cpu_policy <<< "$target"
  RUNTIME_MIN_POLICY_B64="__MIN_POLICY__" "$gcloud_python" -c 'import os,base64; exec(compile(base64.b64decode(os.environ["RUNTIME_MIN_POLICY_B64"]),"runtime_min_policy.py","exec"))' --service="$service" --project=__PROJECT__ --region=__REGION__ --desired="$desired" --apply

done
'@
  return $script.
    Replace("__MIN_POLICY__", [Convert]::ToBase64String([IO.File]::ReadAllBytes((Join-Path $PSScriptRoot "runtime_min_policy.py")))).
    Replace("__CALENDAR__", $calendar).
    Replace("__TARGETS__", ($targets -join " ")).
    Replace("__PROJECT__", $project).
    Replace("__REGION__", $region)
}

$existingScalerJobs = @()
$existingSchedules = @()
if ($Apply) {
  $existingScalerJobs = @(& gcloud run jobs list `
    --project=$project --region=$region --format="value(metadata.name)")
  if ($LASTEXITCODE -ne 0) { throw "failed to list existing runtime scaler jobs" }

  $existingSchedules = @(& gcloud scheduler jobs list `
    --project=$project --location=$region --format="value(name)")
  if ($LASTEXITCODE -ne 0) { throw "failed to list existing runtime scaler schedules" }
  $existingSchedules = @($existingSchedules | ForEach-Object { ($_ -split '/')[-1] })
}
$managedSchedules = [System.Collections.Generic.HashSet[string]]::new()
foreach ($schedule in $manifest.schedules) {
  if ($schedule.name) { [void]$managedSchedules.Add([string]$schedule.name) }
}
$deleteScheduleIds = [System.Collections.Generic.HashSet[string]]::new()
foreach ($scheduleId in @($manifest.delete_schedule_ids)) {
  if ($scheduleId) { [void]$deleteScheduleIds.Add([string]$scheduleId) }
}


foreach ($entry in $manifest.scaler_jobs.PSObject.Properties) {
  $jobName = [string]$entry.Name
  $script = (New-ScalerScript $entry.Value).Replace("`r`n", "`n").Replace("`r", "`n")
  $scriptB64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($script))
  $verb = if ($existingScalerJobs -contains $jobName) { "update" } else { "create" }
  Invoke-Gcloud @(
    "run", "jobs", $verb, $jobName,
    "--project=$project", "--region=$region", "--image=$image",
    "--command=bash", '--args=-c,echo "$SCALER_SCRIPT_B64" | base64 -d | bash',
    "--cpu=1", "--memory=512Mi", "--task-timeout=300s", "--max-retries=1",
    "--service-account=$serviceAccount",
    "--set-env-vars=SCALER_SCRIPT_B64=$scriptB64",
    "--labels=stockvision-owner=runtime-scaling-manifest-v1", "--quiet"
  )
  Invoke-Gcloud @(
    "run", "jobs", "add-iam-policy-binding", $jobName,
    "--project=$project", "--region=$region", "--member=$scalerMember",
    "--role=roles/run.invoker", "--quiet"
  )
  if ($Apply) {
    $jobPolicy = & gcloud run jobs get-iam-policy $jobName --project=$project --region=$region --format=json | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) { throw "failed to verify scaler job IAM: $jobName" }
    $invoker = @($jobPolicy.bindings | Where-Object { $_.role -eq "roles/run.invoker" })
    if (-not ($invoker.members -contains $scalerMember)) {
      throw "scaler job run.invoker binding missing after apply: $jobName $scalerMember"
    }
  }

}

foreach ($schedule in $manifest.schedules) {
  $scheduleName = [string]$schedule.name
  $verb = if ($existingSchedules -contains $scheduleName) { "update" } else { "create" }
  $uri = "https://$region-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/$project/jobs/$($schedule.job):run"
  $scheduleArgs = @(
    "scheduler", "jobs", $verb, "http", $scheduleName,
    "--project=$project", "--location=$region",
    "--schedule=$([string]$schedule.cron)", "--time-zone=$timezone",
    "--uri=$uri", "--http-method=POST",
    "--oauth-service-account-email=$serviceAccount",
    "--oauth-token-scope=https://www.googleapis.com/auth/cloud-platform"
  )
  $hasBody = [bool]($schedule.PSObject.Properties["body"] -and -not [string]::IsNullOrEmpty([string]$schedule.body))
  if ($verb -eq "update" -and -not $hasBody) {
    # Clear legacy httpTarget.body (e.g. "e30=" / "{}") so scaler schedules stay body-free per IaC drift readback.
    # Use --message-body= instead of --clear-message-body: gcloud 590 UpdateHTTPMaskHook omits --clear-message-body
    # from updateMask, so Cloud Scheduler ignores the clear and leaves stale httpTarget.body intact (board#730).
    $scheduleArgs += "--message-body="
  }
  $scheduleArgs += "--quiet"
  Invoke-Gcloud $scheduleArgs
}

foreach ($scheduleName in $existingSchedules) {
  if (-not $managedSchedules.Contains($scheduleName) -and $deleteScheduleIds.Contains($scheduleName)) {
    Invoke-Gcloud @(
      "scheduler", "jobs", "delete", $scheduleName,
      "--project=$project", "--location=$region", "--quiet"
    )
  } elseif (-not $managedSchedules.Contains($scheduleName)) {
    Write-Host "preserve unmanaged runtime scaler schedule: $scheduleName"
  }
}
