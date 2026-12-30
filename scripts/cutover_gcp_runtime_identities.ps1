param(
  [string]$ContractPath = "$PSScriptRoot/../infra/gcp-runtime-identities.json",
  [switch]$Apply,
  [switch]$RemoveDefaultComputeRoles
)

$ErrorActionPreference = "Stop"
$contract = Get-Content -LiteralPath $ContractPath -Raw | ConvertFrom-Json
$project = [string]$contract.project_id
$region = [string]$contract.region
$bucket = [string]$contract.bucket

function Invoke-Gcloud([string[]]$Arguments) {
  $display = "gcloud " + ($Arguments -join " ")
  if (-not $Apply) {
    Write-Host "[dry-run] $display"
    return
  }
  & gcloud @Arguments
  if ($LASTEXITCODE -ne 0) { throw "Failed: $display" }
}

function Invoke-GcloudWithRetry([string[]]$Arguments, [int]$MaxAttempts = 5) {
  if (-not $Apply) {
    Invoke-Gcloud $Arguments
    return
  }
  $display = "gcloud " + ($Arguments -join " ")
  for ($attempt = 1; $attempt -le $MaxAttempts; $attempt++) {
    & gcloud @Arguments
    if ($LASTEXITCODE -eq 0) { return }
    if ($attempt -eq $MaxAttempts) { throw "Failed after $MaxAttempts attempts: $display" }
    $delaySeconds = [Math]::Min(5 * [Math]::Pow(2, $attempt - 1), 30)
    Write-Warning "Attempt $attempt failed; retrying in $delaySeconds seconds: $display"
    Start-Sleep -Seconds $delaySeconds
  }
}

function Ensure-CustomRole([string]$RoleId, [object]$Definition) {
  $permissions = @($Definition.permissions) -join ","
  $arguments = @(
    "iam", "roles", "update", $RoleId,
    "--project=$project", "--title=$([string]$Definition.title)",
    "--stage=$([string]$Definition.stage)", "--permissions=$permissions", "--quiet"
  )
  if ($Apply) {
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
      & gcloud iam roles describe $RoleId --project=$project --format="value(name)" *> $null
      $exists = $LASTEXITCODE -eq 0
    } finally {
      $ErrorActionPreference = $previousPreference
    }
    if (-not $exists) { $arguments[2] = "create" }
  }
  Invoke-Gcloud $arguments
}

function Get-ServiceAccount([string]$Alias) {
  return [string]$contract.service_accounts.$Alias
}

function Ensure-ServiceAccount([string]$Alias) {
  $email = Get-ServiceAccount $Alias
  if (-not $Apply) {
    Write-Host "[dry-run] ensure service account $email"
    return
  }
  $previousPreference = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  try {
    & gcloud iam service-accounts describe $email --project=$project --format="value(email)" *> $null
    $describeCode = $LASTEXITCODE
  } finally {
    $ErrorActionPreference = $previousPreference
  }
  if ($describeCode -eq 0) { return }
  $accountId = $email.Split("@")[0]
  Invoke-Gcloud @("iam", "service-accounts", "create", $accountId, "--project=$project", "--display-name=StockVision $Alias runtime", "--quiet")
}


function Get-ServingRevisionIdentityMismatches([string]$ServiceName, [string]$ExpectedEmail, [object]$Resource = $null) {
  if (-not $Apply) { return @() }
  if ($null -eq $Resource) {
    $Resource = (& gcloud run services describe $ServiceName --project=$project --region=$region --format=json) | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) { throw "Failed to inspect service $ServiceName traffic identity" }
  }
  $mismatches = @()
  foreach ($target in @($Resource.status.traffic)) {
    $percent = if ($null -eq $target.percent) { 0 } else { [int]$target.percent }
    if ($percent -le 0) { continue }
    $revisionName = [string]$target.revisionName
    if (-not $revisionName -and [bool]$target.latestRevision) {
      $revisionName = [string]$Resource.status.latestReadyRevisionName
    }
    if (-not $revisionName) {
      $mismatches += "unknown-serving-revision:${percent}%"
      continue
    }
    $revisionEmail = (& gcloud run revisions describe $revisionName `
      --project=$project --region=$region --format="value(spec.serviceAccountName)").Trim()
    if ($LASTEXITCODE -ne 0) { throw "Failed to inspect revision $revisionName for $ServiceName" }
    if ($revisionEmail -ne $ExpectedEmail) {
      $mismatches += "${revisionName}:${percent}%:${revisionEmail}"
    }
  }
  return @($mismatches)
}

function Assert-ServiceServingIdentity([string]$ServiceName, [string]$ExpectedEmail) {
  if (-not $Apply) { return }
  $resource = (& gcloud run services describe $ServiceName --project=$project --region=$region --format=json) | ConvertFrom-Json
  if ($LASTEXITCODE -ne 0) { throw "Failed to verify service $ServiceName after identity cutover" }
  $mismatches = @(Get-ServingRevisionIdentityMismatches $ServiceName $ExpectedEmail $resource)
  if ($mismatches.Count -gt 0) {
    throw "Service $ServiceName still serves revisions with the wrong identity: $($mismatches -join ', ')"
  }
}
function Get-LiveSecretReferences([string]$Kind, [string]$Name) {
  if ($Kind -eq "service") {
    $resourceJson = & gcloud run services describe $Name --project=$project --region=$region --format=json
  } elseif ($Kind -eq "job") {
    $resourceJson = & gcloud run jobs describe $Name --project=$project --region=$region --format=json
  } else {
    throw "Unsupported Cloud Run resource kind: $Kind"
  }
  if ($LASTEXITCODE -ne 0) { throw "Failed to inspect live $Kind $Name before IAM cutover" }

  $resource = $resourceJson | ConvertFrom-Json
  if ($Kind -eq "service") {
    $runtimeSpec = $resource.spec.template.spec
  } else {
    $runtimeSpec = $resource.spec.template.spec.template.spec
  }

  $references = @()
  foreach ($container in @($runtimeSpec.containers)) {
    foreach ($environmentVariable in @($container.env)) {
      $secretName = [string]$environmentVariable.valueFrom.secretKeyRef.name
      if ($secretName) { $references += $secretName }
    }
  }
  foreach ($volume in @($runtimeSpec.volumes)) {
    $secretName = [string]$volume.secret.secretName
    if ($secretName) { $references += $secretName }
  }
  return @($references | Sort-Object -Unique)
}

function Assert-LiveSecretCoverage {
  $gaps = @()
  foreach ($entry in $contract.services.PSObject.Properties) {
    $alias = [string]$entry.Value
    $declared = @($contract.secret_access.$alias)
    $missing = @(Get-LiveSecretReferences "service" $entry.Name | Where-Object { $_ -notin $declared })
    if ($missing.Count -gt 0) { $gaps += "service $($entry.Name) [$alias]: $($missing -join ', ')" }
  }
  foreach ($entry in $contract.jobs.PSObject.Properties) {
    $alias = [string]$entry.Value
    $declared = @($contract.secret_access.$alias)
    $missing = @(Get-LiveSecretReferences "job" $entry.Name | Where-Object { $_ -notin $declared })
    if ($missing.Count -gt 0) { $gaps += "job $($entry.Name) [$alias]: $($missing -join ', ')" }
  }
  if ($gaps.Count -gt 0) {
    throw "IAM contract does not cover live Secret references. No mutations applied.`n$($gaps -join "`n")"
  }
  Write-Host "[preflight] live Secret references are covered by the IAM contract"
}

function Format-GcloudConditionArg([object]$Condition) {
  $expr = [string]$Condition.expression
  $title = [string]$Condition.title
  $desc = [string]$Condition.description
  if (-not $expr -or -not $title) {
    throw "Cloud SQL IAM condition requires non-empty expression and title"
  }
  $parts = @("expression=$expr", "title=$title")
  if ($desc) { $parts += "description=$desc" }
  $joined = $parts -join ""
  foreach ($delim in @("|", ";", "~")) {
    if ($joined.IndexOf($delim) -lt 0) {
      return "^$delim^" + ($parts -join $delim)
    }
  }
  throw "Unable to choose safe delimiter for gcloud --condition argument"
}

function Assert-CloudSqlBindingsAndForbiddenRoles {
  $hasCloudSql = $null -ne $contract.cloudsql_iam_bindings
  $hasForbidden = $null -ne $contract.forbidden_project_roles
  if (-not $hasCloudSql -and -not $hasForbidden) { return }

  if (-not $Apply) {
    Write-Host "[dry-run] gcloud projects get-iam-policy $project --format=json (readback verification)"
    if ($hasCloudSql) {
      $cs = $contract.cloudsql_iam_bindings
      foreach ($alias in @($cs.service_accounts)) {
        $member = "serviceAccount:$(Get-ServiceAccount ([string]$alias))"
        $rolesList = (@($cs.roles) | ForEach-Object { [string]$_ }) -join ", "
        Write-Host "[dry-run] verify cloudsql_iam_bindings readback: $alias ($member) has [$rolesList] with condition title=$([string]$cs.condition.title) expression=$([string]$cs.condition.expression)"
      }
    }
    if ($hasForbidden) {
      foreach ($entry in $contract.forbidden_project_roles.PSObject.Properties) {
        $alias = [string]$entry.Name
        $member = "serviceAccount:$(Get-ServiceAccount $alias)"
        $forbiddenList = (@($entry.Value) | ForEach-Object { [string]$_ }) -join ", "
        Write-Host "[dry-run] verify forbidden_project_roles absent: $alias ($member) must not hold [$forbiddenList]"
      }
    }
    return
  }

  $policyJson = & gcloud projects get-iam-policy $project --format=json
  if ($LASTEXITCODE -ne 0) { throw "Failed to read back project IAM policy for $project" }
  $policy = $policyJson | ConvertFrom-Json
  $bindings = @($policy.bindings)
  $errors = @()

  if ($hasCloudSql) {
    $cs = $contract.cloudsql_iam_bindings
    $expectedExpr = [string]$cs.condition.expression
    $expectedTitle = [string]$cs.condition.title
    foreach ($alias in @($cs.service_accounts)) {
      $member = "serviceAccount:$(Get-ServiceAccount ([string]$alias))"
      foreach ($role in @($cs.roles)) {
        $roleStr = [string]$role
        $matched = @(
          $bindings | Where-Object {
            ([string]$_.role -eq $roleStr) -and
            ($member -in @($_.members)) -and
            ($null -ne $_.condition) -and
            ([string]$_.condition.expression -eq $expectedExpr) -and
            ([string]$_.condition.title -eq $expectedTitle)
          }
        )
        if ($matched.Count -eq 0) {
          $errors += "missing conditional Cloud SQL binding: $alias ($member) role=$roleStr condition_title=$expectedTitle"
        }
      }
    }
  }

  if ($hasForbidden) {
    foreach ($entry in $contract.forbidden_project_roles.PSObject.Properties) {
      $alias = [string]$entry.Name
      $member = "serviceAccount:$(Get-ServiceAccount $alias)"
      foreach ($role in @($entry.Value)) {
        $roleStr = [string]$role
        $violating = @(
          $bindings | Where-Object {
            ([string]$_.role -eq $roleStr) -and
            ($member -in @($_.members))
          }
        )
        if ($violating.Count -gt 0) {
          $errors += "forbidden_project_roles violation: $alias ($member) holds $roleStr"
        }
      }
    }
  }

  if ($errors.Count -gt 0) {
    throw "Project IAM readback verification failed:`n$($errors -join "`n")"
  }
  Write-Host "[iam-readback] verified Cloud SQL conditional bindings and zero forbidden_project_roles on $project"
}

if ($Apply) {
  Assert-LiveSecretCoverage
}

foreach ($property in $contract.service_accounts.PSObject.Properties) {
  Ensure-ServiceAccount $property.Name
}
foreach ($entry in $contract.custom_roles.PSObject.Properties) {
  Ensure-CustomRole $entry.Name $entry.Value
}

foreach ($entry in $contract.project_roles.PSObject.Properties) {
  $member = "serviceAccount:$(Get-ServiceAccount $entry.Name)"
  foreach ($role in $entry.Value) {
    Invoke-Gcloud @(
      "projects", "add-iam-policy-binding", $project,
      "--member=$member", "--role=$([string]$role)", "--quiet"
    )
  }
}

if ($null -ne $contract.cloudsql_iam_bindings) {
  $cs = $contract.cloudsql_iam_bindings
  $conditionArg = Format-GcloudConditionArg $cs.condition
  foreach ($alias in @($cs.service_accounts)) {
    $member = "serviceAccount:$(Get-ServiceAccount ([string]$alias))"
    foreach ($role in @($cs.roles)) {
      Invoke-Gcloud @(
        "projects", "add-iam-policy-binding", $project,
        "--member=$member", "--role=$([string]$role)",
        "--condition=$conditionArg", "--quiet"
      )
    }
  }
}

Assert-CloudSqlBindingsAndForbiddenRoles

foreach ($entry in $contract.secret_access.PSObject.Properties) {
  $member = "serviceAccount:$(Get-ServiceAccount $entry.Name)"
  foreach ($secret in $entry.Value) {
    Invoke-Gcloud @(
      "secrets", "add-iam-policy-binding", [string]$secret,
      "--project=$project", "--member=$member",
      "--role=roles/secretmanager.secretAccessor", "--quiet"
    )
  }
}

foreach ($alias in $contract.bucket_object_admin) {
  $member = "serviceAccount:$(Get-ServiceAccount ([string]$alias))"
  Invoke-Gcloud @(
    "storage", "buckets", "add-iam-policy-binding", "gs://$bucket",
    "--member=$member", "--role=roles/storage.objectAdmin", "--quiet"
  )
}

foreach ($entry in $contract.bucket_metadata_readers.PSObject.Properties) {
  $member = "serviceAccount:$(Get-ServiceAccount $entry.Name)"
  $role = "projects/$project/roles/$([string]$entry.Value)"
  Invoke-Gcloud @(
    "storage", "buckets", "add-iam-policy-binding", "gs://$bucket",
    "--member=$member", "--role=$role", "--quiet"
  )
}

foreach ($entry in $contract.artifact_registry_readers.PSObject.Properties) {
  $member = "serviceAccount:$(Get-ServiceAccount $entry.Name)"
  foreach ($repository in $entry.Value) {
    Invoke-Gcloud @(
      "artifacts", "repositories", "add-iam-policy-binding", [string]$repository,
      "--project=$project", "--location=$region", "--member=$member",
      "--role=roles/artifactregistry.reader", "--quiet"
    )
  }
}


foreach ($entry in $contract.job_invokers.PSObject.Properties) {
  $member = "serviceAccount:$(Get-ServiceAccount $entry.Name)"
  foreach ($job in $entry.Value) {
    foreach ($role in @("roles/run.invoker", "roles/run.viewer")) {
      Invoke-Gcloud @(
        "run", "jobs", "add-iam-policy-binding", [string]$job,
        "--project=$project", "--region=$region", "--member=$member",
        "--role=$role", "--quiet"
      )
    }
  }
}

foreach ($entry in $contract.job_override_invokers.PSObject.Properties) {
  $member = "serviceAccount:$(Get-ServiceAccount $entry.Name)"
  foreach ($jobEntry in $entry.Value.PSObject.Properties) {
    $role = "projects/$project/roles/$([string]$jobEntry.Value)"
    Invoke-Gcloud @(
      "run", "jobs", "add-iam-policy-binding", $jobEntry.Name,
      "--project=$project", "--region=$region", "--member=$member",
      "--role=$role", "--quiet"
    )
  }
}
$scalerEmail = Get-ServiceAccount "scaler"
$scalerMember = "serviceAccount:$scalerEmail"
$scalerJobs = @($contract.scheduler_oauth_callers.PSObject.Properties.Value | Sort-Object -Unique)
foreach ($job in $scalerJobs) {
  Invoke-Gcloud @(
    "run", "jobs", "add-iam-policy-binding", [string]$job,
    "--project=$project", "--region=$region", "--member=$scalerMember",
    "--role=roles/run.invoker", "--quiet"
  )
}

foreach ($entry in $contract.scheduler_oauth_callers.PSObject.Properties) {
  Invoke-Gcloud @(
    "scheduler", "jobs", "update", "http", $entry.Name,
    "--project=$project", "--location=$region",
    "--oauth-service-account-email=$scalerEmail",
    "--oauth-token-scope=https://www.googleapis.com/auth/cloud-platform",
    "--quiet"
  )
}

foreach ($entry in $contract.service_invokers.PSObject.Properties) {
  foreach ($alias in $entry.Value) {
    $member = "serviceAccount:$(Get-ServiceAccount ([string]$alias))"
    Invoke-Gcloud @(
      "run", "services", "add-iam-policy-binding", $entry.Name,
      "--project=$project", "--region=$region", "--member=$member",
      "--role=roles/run.invoker", "--quiet"
    )
  }
}

foreach ($service in $contract.scaler_targets) {
  Invoke-Gcloud @(
    "run", "services", "add-iam-policy-binding", [string]$service,
    "--project=$project", "--region=$region", "--member=$scalerMember",
    "--role=roles/run.developer", "--quiet"
  )
  $runtimeAlias = [string]$contract.services.$service
  $runtimeServiceAccount = Get-ServiceAccount $runtimeAlias
  Invoke-Gcloud @(
    "iam", "service-accounts", "add-iam-policy-binding", $runtimeServiceAccount,
    "--project=$project", "--member=$scalerMember",
    "--role=roles/iam.serviceAccountUser", "--quiet"
  )
}

foreach ($entry in $contract.services.PSObject.Properties) {
  $email = Get-ServiceAccount ([string]$entry.Value)
  if ($Apply) {
    $resource = (& gcloud run services describe $entry.Name --project=$project --region=$region --format=json) | ConvertFrom-Json
    $actual = [string]$resource.spec.template.spec.serviceAccountName
    $ready = [string]($resource.status.conditions | Where-Object type -eq "Ready" | Select-Object -First 1 -ExpandProperty status)
    $servingMismatches = @(Get-ServingRevisionIdentityMismatches $entry.Name $email $resource)
    if ($actual -eq $email -and $ready -eq "True" -and $servingMismatches.Count -eq 0) {
      Write-Host "[identity-cutover] service already correct $($entry.Name) -> $email"
      continue
    }
    if ($actual -eq $email -and $ready -eq "True") {
      Write-Warning "Template identity is correct but serving traffic is stale for $($entry.Name): $($servingMismatches -join ', ')"
      Invoke-GcloudWithRetry @(
        "run", "services", "update-traffic", $entry.Name,
        "--project=$project", "--region=$region", "--to-latest", "--quiet"
      )
      Assert-ServiceServingIdentity $entry.Name $email
      continue
    }
  }
  Invoke-GcloudWithRetry @(
    "run", "services", "update", $entry.Name,
    "--project=$project", "--region=$region", "--service-account=$email", "--quiet"
  )
  Assert-ServiceServingIdentity $entry.Name $email
}

foreach ($entry in $contract.jobs.PSObject.Properties) {
  $email = Get-ServiceAccount ([string]$entry.Value)
  if ($Apply) {
    $resource = (& gcloud run jobs describe $entry.Name --project=$project --region=$region --format=json) | ConvertFrom-Json
    $actual = [string]$resource.spec.template.spec.template.spec.serviceAccountName
    $ready = [string]($resource.status.conditions | Where-Object type -eq "Ready" | Select-Object -First 1 -ExpandProperty status)
    if ($actual -eq $email -and $ready -eq "True") {
      Write-Host "[identity-cutover] job already correct $($entry.Name) -> $email"
      continue
    }
  }
  Invoke-GcloudWithRetry @(
    "run", "jobs", "update", $entry.Name,
    "--project=$project", "--region=$region", "--service-account=$email", "--quiet"
  )
}

if ($RemoveDefaultComputeRoles) {
  if (-not $Apply) {
    Write-Host "[dry-run] default role removal requires -Apply after identity cutover verification"
  } else {
    $defaultEmail = [string]$contract.default_compute_identity.email
    foreach ($entry in $contract.services.PSObject.Properties) {
      $resource = (& gcloud run services describe $entry.Name --project=$project --region=$region --format=json) | ConvertFrom-Json
      $actual = [string]$resource.spec.template.spec.serviceAccountName
      if ($actual -eq $defaultEmail) { throw "Refusing role removal: service $($entry.Name) still uses $defaultEmail" }
      $expected = Get-ServiceAccount ([string]$entry.Value)
      $mismatches = @(Get-ServingRevisionIdentityMismatches $entry.Name $expected $resource)
      if ($mismatches.Count -gt 0) { throw "Refusing role removal: service $($entry.Name) serving revision identity drift: $($mismatches -join ', ')" }
    }
    foreach ($entry in $contract.jobs.PSObject.Properties) {
      $actual = (& gcloud run jobs describe $entry.Name --project=$project --region=$region --format="value(spec.template.spec.template.spec.serviceAccountName)").Trim()
      if ($actual -eq $defaultEmail) { throw "Refusing role removal: job $($entry.Name) still uses $defaultEmail" }
    }
    foreach ($entry in $contract.scheduler_oauth_callers.PSObject.Properties) {
      $actual = (& gcloud scheduler jobs describe $entry.Name --project=$project --location=$region --format="value(httpTarget.oauthToken.serviceAccountEmail)").Trim()
      if ($actual -eq $defaultEmail) { throw "Refusing role removal: scheduler $($entry.Name) still uses $defaultEmail for OAuth" }
    }
    $member = "serviceAccount:$defaultEmail"
    foreach ($role in $contract.default_compute_identity.forbidden_project_roles) {
      Invoke-Gcloud @(
        "projects", "remove-iam-policy-binding", $project,
        "--member=$member", "--role=$([string]$role)", "--quiet"
      )
    }
  }
}

if (-not $Apply) {
  Write-Host "Dry run only. Re-run with -Apply after reviewing this plan."
} elseif (-not $RemoveDefaultComputeRoles) {
  Write-Host "Identity grants and workload cutover applied. Verify production, then run again with -Apply -RemoveDefaultComputeRoles."
}
