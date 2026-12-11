param(
  [Parameter(Mandatory = $true)]
  [ValidateSet('Budget', 'ApiEvidence', 'DisableApis')]
  [string]$Action,

  [Parameter(Mandatory = $true)]
  [ValidateSet('DryRun', 'Evidence', 'Apply')]
  [string]$Mode,

  [string]$Project,
  [string]$BillingAccount,
  [Nullable[decimal]]$Amount,
  [string]$Currency,
  [string]$CreditTreatment,
  [string]$BillingExportTable,
  [string[]]$Services
)

# Fail fast on unhandled PowerShell errors.
$ErrorActionPreference = 'Stop'

# Static policy constants (no billing account, amount, or table defaults).
$BudgetDisplayName = 'stockvision-monthly-cost'
$AllowedExactServices = @(
  'ondemandscanning.googleapis.com',
  'dataplex.googleapis.com',
  'dataform.googleapis.com',
  'analyticshub.googleapis.com'
)
$AllowedStitchPattern = '^stitch[a-z0-9-]*\.googleapis\.com$'
$BillingAccountPattern = '(?i)\b[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}\b'
$BucketUriPattern = '(?i)gs[:]//[^\s"''`]+'
$MaxBillingQueryBytes = 1073741824

# Redact access tokens, billing account IDs, and bucket URIs before printing.
function Format-RedactedText {
  param([string]$Text)
  if ([string]::IsNullOrEmpty($Text)) { return '' }
  $sanitized = [regex]::Replace($Text, 'ya29\.[0-9A-Za-z._-]+', '<access-token>')
  $sanitized = [regex]::Replace($sanitized, $BillingAccountPattern, '<billing-account>')
  $sanitized = [regex]::Replace($sanitized, $BucketUriPattern, '<gcs-uri>')
  return $sanitized
}

# Validate required non-empty parameter values.
function Assert-RequiredParam {
  param(
    [string]$Name,
    [string]$Value
  )
  if ([string]::IsNullOrWhiteSpace($Value)) {
    throw "Missing required parameter: -$Name"
  }
}

# Validate every service against the strict unused-API allowlist before any external call.
function Resolve-AllowedServices {
  param([string[]]$CandidateServices)
  if ($null -eq $CandidateServices -or $CandidateServices.Count -eq 0) {
    throw 'Missing required parameter: -Services (non-empty allowlisted API list required)'
  }
  $resolved = @()
  foreach ($entry in $CandidateServices) {
    foreach ($part in ([string]$entry -split ',')) {
      $trimmed = $part.Trim()
      if ([string]::IsNullOrEmpty($trimmed)) { continue }
      $isExact = $AllowedExactServices -contains $trimmed
      $isStitch = $trimmed -match $AllowedStitchPattern
      if (-not ($isExact -or $isStitch)) {
        throw "Service not in allowlist: $trimmed"
      }
      $resolved += $trimmed
    }
  }
  if ($resolved.Count -eq 0) {
    throw 'Missing required parameter: -Services (non-empty allowlisted API list required)'
  }
  return $resolved
}

# Single external-call wrapper; returns immediately without invoking external tools in DryRun mode.
function Invoke-ExternalTool {
  param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('gcloud', 'bq', 'rest')]
    [string]$Kind,

    [string[]]$Arguments = @(),
    [string]$Uri = '',
    [string]$Method = 'GET',
    [hashtable]$Headers = @{},
    [switch]$AllowFailure,
    [switch]$SensitiveOutput
  )

  if ($Kind -eq 'rest') {
    $displayCmd = Format-RedactedText ("REST $Method $Uri (Authorization: Bearer <in-memory-token>)")
  } else {
    $displayCmd = Format-RedactedText ("$Kind " + ($Arguments -join ' '))
  }
  Write-Host $displayCmd

  if ($Mode -eq 'DryRun') {
    return [pscustomobject]@{
      ExitCode    = 0
      Output      = ''
      ErrorOutput = ''
    }
  }

  if ($Kind -eq 'gcloud') {
    $errFile = [System.IO.Path]::GetTempFileName()
    try {
      $rawStdout = & gcloud @Arguments 2>$errFile
      $exitCode = $LASTEXITCODE
      $stdoutText = (@($rawStdout) | ForEach-Object { [string]$_ }) -join "`n"
      $stderrRaw = if (Test-Path -LiteralPath $errFile) {
        [System.IO.File]::ReadAllText($errFile)
      } else { '' }
      $stderrText = if ($null -eq $stderrRaw) { '' } else { [string]$stderrRaw }
    } finally {
      Remove-Item -LiteralPath $errFile -Force -ErrorAction SilentlyContinue
    }
    if ($exitCode -ne 0 -and -not $AllowFailure) {
      $errDetail = (@($stderrText.Trim(), $stdoutText.Trim()) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }) -join ' | '
      throw "gcloud failed ($exitCode): $(Format-RedactedText $errDetail)"
    }
    return [pscustomobject]@{
      ExitCode    = $exitCode
      Output      = $(if ($SensitiveOutput) { $stdoutText.Trim() } else { $stdoutText })
      ErrorOutput = $stderrText.Trim()
    }
  }

  if ($Kind -eq 'bq') {
    $errFile = [System.IO.Path]::GetTempFileName()
    try {
      $rawStdout = & bq @Arguments 2>$errFile
      $exitCode = $LASTEXITCODE
      $stdoutText = (@($rawStdout) | ForEach-Object { [string]$_ }) -join "`n"
      $stderrRaw = if (Test-Path -LiteralPath $errFile) {
        [System.IO.File]::ReadAllText($errFile)
      } else { '' }
      $stderrText = if ($null -eq $stderrRaw) { '' } else { [string]$stderrRaw }
    } finally {
      Remove-Item -LiteralPath $errFile -Force -ErrorAction SilentlyContinue
    }
    if ($exitCode -ne 0 -and -not $AllowFailure) {
      $errDetail = (@($stderrText.Trim(), $stdoutText.Trim()) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }) -join ' | '
      throw "bq failed ($exitCode): $(Format-RedactedText $errDetail)"
    }
    return [pscustomobject]@{
      ExitCode    = $exitCode
      Output      = $stdoutText
      ErrorOutput = $stderrText.Trim()
    }
  }

  try {
    $response = Invoke-RestMethod -Method $Method -Uri $Uri -Headers $Headers
  } catch {
    $redactedErr = Format-RedactedText ([string]$_.Exception.Message)
    throw "REST $Method request failed: $redactedErr"
  }
  return [pscustomobject]@{
    ExitCode    = 0
    Output      = $response
    ErrorOutput = ''
  }
}

# Execute Budget guardrail action (DryRun, Evidence, or Apply).
function Invoke-BudgetAction {
  Assert-RequiredParam -Name 'Project' -Value $Project
  Assert-RequiredParam -Name 'BillingAccount' -Value $BillingAccount

  if ($Mode -eq 'Evidence') {
    # Read billingbudgets API status, billing account currency, linked projects, and existing budgets.
    $apiRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
      'services', 'list', '--enabled',
      "--project=$Project",
      '--filter=config.name:billingbudgets.googleapis.com',
      '--format=value(config.name)'
    )
    $acctRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
      'billing', 'accounts', 'describe', $BillingAccount,
      '--format=json'
    )
    $projRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
      'billing', 'projects', 'list',
      "--billing-account=$BillingAccount",
      '--format=json'
    )

    $apiEnabled = -not [string]::IsNullOrWhiteSpace($apiRes.Output)
    $acctObj = $acctRes.Output | ConvertFrom-Json
    $projList = @($projRes.Output | ConvertFrom-Json)
    $projectIds = @($projList | ForEach-Object { $_.projectId })

    Write-Host "billingbudgets_enabled=$apiEnabled"
    Write-Host "currency_code=$($acctObj.currencyCode)"
    Write-Host "account_open=$($acctObj.open)"
    Write-Host ("linked_projects=" + ($projectIds -join ','))

    if ($apiEnabled) {
      $budgetsRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
        'billing', 'budgets', 'list',
        "--billing-account=$BillingAccount",
        '--format=json'
      )
      $budgets = @($budgetsRes.Output | ConvertFrom-Json)
      $names = @($budgets | ForEach-Object { $_.displayName })
      Write-Host ("existing_budgets=" + ($names -join ','))
    } else {
      Write-Host 'existing_budgets=<billingbudgets-api-disabled>'
    }
    return
  }

  # Validate required budget creation parameters for DryRun and Apply.
  if ($null -eq $Amount -or $Amount -le 0) {
    throw 'Missing or invalid required parameter: -Amount (must be > 0)'
  }
  Assert-RequiredParam -Name 'Currency' -Value $Currency
  if ($Currency -notmatch '^[A-Z]{3}$') {
    throw "Invalid -Currency: $Currency (expected 3-letter ISO code)"
  }
  Assert-RequiredParam -Name 'CreditTreatment' -Value $CreditTreatment
  $allowedTreatments = @('exclude-all-credits', 'include-all-credits', 'include-specified-credits')
  if ($allowedTreatments -notcontains $CreditTreatment) {
    throw "Invalid -CreditTreatment: $CreditTreatment"
  }

  $amountSpec = "{0}{1}" -f ([string]$Amount), $Currency

  # Step 1: Enable billingbudgets API on the target project.
  [void](Invoke-ExternalTool -Kind gcloud -Arguments @(
    'services', 'enable', 'billingbudgets.googleapis.com',
    "--project=$Project"
  ))

  # Step 2: Check for an existing budget with the same display name; stop without overwrite if found.
  $preListRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
    'billing', 'budgets', 'list',
    "--billing-account=$BillingAccount",
    '--format=json'
  )
  if ($Mode -eq 'Apply') {
    $existingBudgets = @($preListRes.Output | ConvertFrom-Json)
    $duplicate = @($existingBudgets | Where-Object { $_.displayName -eq $BudgetDisplayName })
    if ($duplicate.Count -gt 0) {
      throw "Budget already exists ($BudgetDisplayName); stopping without create or overwrite"
    }
  }

  # Step 3: Create notification-only monthly budget (50%, 90%, 100% current spend; default IAM recipients only).
  [void](Invoke-ExternalTool -Kind gcloud -Arguments @(
    'billing', 'budgets', 'create',
    "--billing-account=$BillingAccount",
    "--display-name=$BudgetDisplayName",
    "--budget-amount=$amountSpec",
    '--calendar-period=month',
    "--credit-types-treatment=$CreditTreatment",
    '--threshold-rule=percent=0.5,basis=current-spend',
    '--threshold-rule=percent=0.9,basis=current-spend',
    '--threshold-rule=percent=1.0,basis=current-spend'
  ))

  # Step 4: Read back created budget and assert notification-only invariants.
  $postListRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
    'billing', 'budgets', 'list',
    "--billing-account=$BillingAccount",
    '--format=json'
  )
  if ($Mode -eq 'Apply') {
    $postBudgets = @($postListRes.Output | ConvertFrom-Json)
    $matched = @($postBudgets | Where-Object { $_.displayName -eq $BudgetDisplayName })
    if ($matched.Count -ne 1) {
      throw "Expected exactly 1 budget named $BudgetDisplayName after apply, found $($matched.Count)"
    }
    $created = $matched[0]
    $specAmount = $created.amount.specifiedAmount
    if ($null -eq $specAmount -or [string]$specAmount.currencyCode -ne $Currency -or [decimal]$specAmount.units -ne [decimal]$Amount) {
      throw "Created budget specifiedAmount mismatch: expected $Amount $Currency"
    }
    $rules = @($created.thresholdRules)
    if ($rules.Count -ne 3) {
      throw "Expected exactly 3 thresholdRules on created budget, found $($rules.Count)"
    }
    foreach ($rule in $rules) {
      if ([string]$rule.spendBasis -ne 'CURRENT_SPEND') {
        throw "Unexpected spendBasis on created budget thresholdRule: $($rule.spendBasis)"
      }
    }
    $sortedPercents = @($rules | ForEach-Object { [double]$_.thresholdPercent } | Sort-Object)
    if (($sortedPercents -join ',') -ne '0.5,0.9,1') {
      throw "Unexpected thresholdPercent values on created budget: $($sortedPercents -join ',')"
    }
    $allowedNotificationKeys = @('disableDefaultIamRecipients', 'enableProjectLevelRecipients', 'schemaVersion')
    if ($null -ne $created.notificationsRule) {
      foreach ($prop in $created.notificationsRule.PSObject.Properties) {
        if ($allowedNotificationKeys -notcontains $prop.Name) {
          throw "Unexpected notificationsRule key detected on created budget: $($prop.Name)"
        }
      }
    }
    $amountJson = Format-RedactedText ($created.amount | ConvertTo-Json -Compress)
    $rulesJson = Format-RedactedText ($created.thresholdRules | ConvertTo-Json -Compress)
    $notifJson = Format-RedactedText ($created.notificationsRule | ConvertTo-Json -Compress)
    Write-Host "budget_verified=$BudgetDisplayName"
    Write-Host "amount=$amountJson"
    Write-Host "threshold_rules=$rulesJson"
    Write-Host "notifications_rule=$notifJson"
  }
}

# Build keyword list for matching billing export service.description and sku.description by API name.
function Get-ServiceCostKeywords {
  param([string]$ServiceName)
  switch -Regex ($ServiceName) {
    '^ondemandscanning\.googleapis\.com$' { return @('on-demand scanning', 'ondemandscanning', 'container scanning', 'artifact analysis', 'container analysis') }
    '^dataplex\.googleapis\.com$' { return @('dataplex') }
    '^dataform\.googleapis\.com$' { return @('dataform') }
    '^analyticshub\.googleapis\.com$' { return @('analytics hub', 'analyticshub') }
    '^stitch[a-z0-9-]*\.googleapis\.com$' { return @('stitch') }
    default { return @($ServiceName.Split('.')[0]) }
  }
}

# Execute read-only 30-day API usage and billing cost evidence collection.
function Invoke-ApiEvidenceAction {
  if ($Mode -eq 'Apply') {
    throw 'ApiEvidence is read-only; use -Mode DryRun or -Mode Evidence'
  }
  Assert-RequiredParam -Name 'Project' -Value $Project
  Assert-RequiredParam -Name 'BillingExportTable' -Value $BillingExportTable

  if ($Mode -eq 'Evidence' -and $BillingExportTable -notmatch '^[A-Za-z0-9_.\-:]+$') {
    throw 'Invalid -BillingExportTable format'
  }

  # Validate explicit -Services allowlist before any external call.
  $preValidatedServices = $null
  if ($null -ne $Services -and $Services.Count -gt 0) {
    $preValidatedServices = @(Resolve-AllowedServices -CandidateServices $Services)
  }

  # Discover enabled services (including exact stitch service name if enabled).
  $enabledRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
    'services', 'list', '--enabled',
    "--project=$Project",
    '--format=value(config.name)'
  )
  [void](Invoke-ExternalTool -Kind gcloud -Arguments @(
    'services', 'list', '--enabled',
    "--project=$Project",
    '--filter=config.name:stitch',
    '--format=value(config.name)'
  ))

  $enabledSet = [System.Collections.Generic.HashSet[string]]::new()
  foreach ($line in ($enabledRes.Output -split "`r?`n")) {
    $name = $line.Trim()
    if ($name) { [void]$enabledSet.Add($name) }
  }

  $targetServices = @()
  if ($null -ne $preValidatedServices) {
    $targetServices = @($preValidatedServices)
  } else {
    $targetServices = @($AllowedExactServices)
    $discoveredStitch = @($enabledSet | Where-Object { $_ -match $AllowedStitchPattern } | Sort-Object)
    if ($discoveredStitch.Count -gt 0) {
      $targetServices += $discoveredStitch
    } else {
      $targetServices += 'stitch.googleapis.com'
    }
  }

  # Query 30-day Cloud Monitoring request_count per service using an in-memory access token.
  $endUtc = [DateTimeOffset]::UtcNow
  $startUtc = $endUtc.AddDays(-30)
  $startIso = $startUtc.ToString('yyyy-MM-ddTHH:mm:ssZ')
  $endIso = $endUtc.ToString('yyyy-MM-ddTHH:mm:ssZ')

  $requestsByService = @{}
  $accessToken = $null
  $authHeaders = $null
  try {
    $tokenRes = Invoke-ExternalTool -Kind gcloud -Arguments @('auth', 'print-access-token') -SensitiveOutput
    $accessToken = [string]$tokenRes.Output
    if ($Mode -ne 'DryRun') {
      if ($accessToken -match "[\r\n]" -or $accessToken -notmatch '^ya29\.[0-9A-Za-z._-]+$') {
        throw 'Invalid access token format returned by gcloud auth print-access-token'
      }
    }
    $authHeaders = @{ Authorization = "Bearer $accessToken" }

    foreach ($svc in $targetServices) {
      $filterExpr = 'metric.type="serviceruntime.googleapis.com/api/request_count" AND resource.type="consumed_api" AND resource.labels.service="' + $svc + '"'
      $encodedFilter = [Uri]::EscapeDataString($filterExpr)
      $uri = "https://monitoring.googleapis.com/v3/projects/$Project/timeSeries?filter=$encodedFilter&interval.startTime=$startIso&interval.endTime=$endIso&aggregation.alignmentPeriod=2592000s&aggregation.perSeriesAligner=ALIGN_SUM&aggregation.crossSeriesReducer=REDUCE_SUM&view=FULL"
      $monRes = Invoke-ExternalTool -Kind rest -Method 'GET' -Uri $uri -Headers $authHeaders

      $totalReqs = [int64]0
      if ($Mode -eq 'Evidence' -and $null -ne $monRes.Output -and $null -ne $monRes.Output.timeSeries) {
        foreach ($series in @($monRes.Output.timeSeries)) {
          foreach ($pt in @($series.points)) {
            if ($null -ne $pt.value.int64Value) {
              $totalReqs += [int64]$pt.value.int64Value
            } elseif ($null -ne $pt.value.doubleValue) {
              $totalReqs += [int64][Math]::Round([double]$pt.value.doubleValue)
            }
          }
        }
      }
      $requestsByService[$svc] = $totalReqs
    }
  } finally {
    Remove-Variable -Name accessToken -ErrorAction SilentlyContinue
    Remove-Variable -Name authHeaders -ErrorAction SilentlyContinue
  }

  # Query 30-day billing export cost across both service.description and sku.description (dry_run first, then bounded execution).
  $sql = "SELECT LOWER(service.description) AS service_desc, LOWER(COALESCE(sku.description, '')) AS sku_desc, ROUND(SUM(cost), 6) AS cost_30d FROM ``$BillingExportTable`` WHERE usage_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY) AND (LOWER(service.description) LIKE '%scanning%' OR LOWER(service.description) LIKE '%artifact analysis%' OR LOWER(service.description) LIKE '%container analysis%' OR LOWER(service.description) LIKE '%dataplex%' OR LOWER(service.description) LIKE '%dataform%' OR LOWER(service.description) LIKE '%analytics hub%' OR LOWER(service.description) LIKE '%analyticshub%' OR LOWER(service.description) LIKE '%stitch%' OR LOWER(COALESCE(sku.description, '')) LIKE '%scanning%' OR LOWER(COALESCE(sku.description, '')) LIKE '%artifact analysis%' OR LOWER(COALESCE(sku.description, '')) LIKE '%container analysis%' OR LOWER(COALESCE(sku.description, '')) LIKE '%dataplex%' OR LOWER(COALESCE(sku.description, '')) LIKE '%dataform%' OR LOWER(COALESCE(sku.description, '')) LIKE '%analytics hub%' OR LOWER(COALESCE(sku.description, '')) LIKE '%analyticshub%' OR LOWER(COALESCE(sku.description, '')) LIKE '%stitch%') GROUP BY 1, 2"

  [void](Invoke-ExternalTool -Kind bq -Arguments @(
    'query', '--use_legacy_sql=false', '--dry_run', '--format=json', $sql
  ))
  $costRes = Invoke-ExternalTool -Kind bq -Arguments @(
    'query', '--use_legacy_sql=false', "--maximum_bytes_billed=$MaxBillingQueryBytes", '--format=json', $sql
  )

  $costRows = @()
  if ($Mode -eq 'Evidence' -and -not [string]::IsNullOrWhiteSpace($costRes.Output)) {
    $costRows = @($costRes.Output | ConvertFrom-Json)
  }

  # Print normalized evidence table.
  Write-Host 'service | enabled | requests_30d | cost_30d'
  foreach ($svc in $targetServices) {
    $isEnabled = if ($Mode -eq 'DryRun') { '<dry-run>' } else { [string]$enabledSet.Contains($svc) }
    $reqCount = if ($Mode -eq 'DryRun') { '<dry-run>' } else { [string]$requestsByService[$svc] }
    $costVal = [decimal]0
    if ($Mode -eq 'Evidence') {
      $keywords = Get-ServiceCostKeywords -ServiceName $svc
      foreach ($row in $costRows) {
        $desc = ("{0} {1}" -f [string]$row.service_desc, [string]$row.sku_desc)
        foreach ($kw in $keywords) {
          if ($desc.Contains($kw)) {
            $costVal += [decimal]$row.cost_30d
            break
          }
        }
      }
    }
    $costStr = if ($Mode -eq 'DryRun') { '<dry-run>' } else { [string]$costVal }
    Write-Host "$svc | $isEnabled | $reqCount | $costStr"
  }
}

# Disable allowlisted unused APIs one by one without force flags, preserving dependencies.
function Invoke-DisableApisAction {
  if ($Mode -eq 'Evidence') {
    throw 'DisableApis does not support -Mode Evidence; use -Action ApiEvidence -Mode Evidence'
  }
  Assert-RequiredParam -Name 'Project' -Value $Project
  $targetServices = @(Resolve-AllowedServices -CandidateServices $Services)

  $results = @()
  foreach ($svc in $targetServices) {
    $disableRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
      'services', 'disable', $svc,
      "--project=$Project",
      '--quiet'
    ) -AllowFailure

    if ($Mode -eq 'Apply') {
      if ($disableRes.ExitCode -eq 0) {
        $results += [pscustomobject]@{ Service = $svc; Status = 'disabled'; Detail = '' }
      } else {
        $rawErr = (@($disableRes.ErrorOutput, $disableRes.Output) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }) -join ' | '
        $sanitizedErr = Format-RedactedText ($rawErr -replace "`r?`n", ' ')
        Write-Host "SKIPPED $svc (kept enabled): $sanitizedErr"
        $results += [pscustomobject]@{ Service = $svc; Status = 'kept_enabled'; Detail = $sanitizedErr }
      }
    }
  }

  # Read back enabled services after disable pass to confirm BigQuery and target state.
  $postEnabledRes = Invoke-ExternalTool -Kind gcloud -Arguments @(
    'services', 'list', '--enabled',
    "--project=$Project",
    '--format=value(config.name)'
  )
  if ($Mode -eq 'Apply') {
    $postSet = [System.Collections.Generic.HashSet[string]]::new()
    foreach ($line in ($postEnabledRes.Output -split "`r?`n")) {
      $name = $line.Trim()
      if ($name) { [void]$postSet.Add($name) }
    }
    Write-Host ("bigquery_enabled=" + $postSet.Contains('bigquery.googleapis.com'))
    foreach ($r in $results) {
      Write-Host ("disable_result service=$($r.Service) status=$($r.Status) still_enabled=$($postSet.Contains($r.Service))")
    }
  }
}

# Route execution to the selected guardrail action.
switch ($Action) {
  'Budget' { Invoke-BudgetAction }
  'ApiEvidence' { Invoke-ApiEvidenceAction }
  'DisableApis' { Invoke-DisableApisAction }
}
