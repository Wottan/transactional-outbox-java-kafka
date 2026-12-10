#Requires -Version 7.2
[CmdletBinding()]
param(
    [string]$RecordPath,
    [switch]$Reuse,
    [switch]$NoCache
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
. (Join-Path $PSScriptRoot 'Stage1ImageRun.ps1')
if ($Reuse -and (!$RecordPath -or $NoCache)) {
    throw 'Reuse requires a preparation record and does not build images'
}
if (!$env:JAVA_HOME -or
    'IMPLEMENTOR_VERSION="Temurin-21.0.13.1+2"' -cnotin (Get-Content -LiteralPath (Join-Path $env:JAVA_HOME 'release'))) {
    throw 'Set JAVA_HOME to the approved Temurin 21.0.13.1+2 JDK'
}
if ($RecordPath) {
    $RecordPath = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($RecordPath)
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if (!$Reuse) {
        $runId = [Guid]::NewGuid().ToString('N')
        if (!$RecordPath) {
            $RecordPath = Join-Path ([IO.Path]::GetTempPath()) "pub004-$runId.json"
        }
        & (Join-Path $PSScriptRoot 'Prepare-Stage1Images.ps1') -RunId $runId -RecordPath $RecordPath -NoCache:$NoCache
    }
    $run = Read-Stage1ImageRun $RecordPath
    $envFile = New-TemporaryFile
    $oldPostgres = $env:PUB004_POSTGRES_IMAGE
    $oldKafka = $env:PUB004_KAFKA_IMAGE
    try {
        $env:PUB004_POSTGRES_IMAGE = $run.images.postgres.tag
        $env:PUB004_KAFKA_IMAGE = $run.images.kafka.tag
        $names = Select-String -LiteralPath 'infra/.env.example' -Pattern '^[A-Z_]+=$'
        $names | ForEach-Object {
            $_.Line + [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(24))
        } | Set-Content -LiteralPath $envFile.FullName
        $compose = @('compose', '--env-file', $envFile.FullName, '-f', 'infra/docker-compose.yml',
            '-f', 'infra/docker-compose.security-candidate.yml', 'config')
        Invoke-Stage1Docker @compose --quiet
        $selected = @(Invoke-Stage1Docker @compose --images)
        if ($selected.Count -ne 4 -or
            @($selected | Where-Object { $_ -ceq $run.images.postgres.tag }).Count -ne 2 -or
            @($selected | Where-Object { $_ -ceq $run.images.kafka.tag }).Count -ne 2) {
            throw 'Compose selected images outside this run'
        }
    } finally {
        $env:PUB004_POSTGRES_IMAGE = $oldPostgres
        $env:PUB004_KAFKA_IMAGE = $oldKafka
        Remove-Item -LiteralPath $envFile.FullName -Force
    }
    $run = Read-Stage1ImageRun $RecordPath
    $mavenArguments = @('-B', "-Dpub004.postgres.test-image=$($run.images.postgres.tag)",
        "-Dpub004.kafka.test-image=$($run.images.kafka.tag)",
        "-Dpub004.kafka.expected-image-id=$($run.images.kafka.id)", 'verify')
    if ($IsWindows) {
        ./mvnw.cmd @mavenArguments
    } else {
        sh ./mvnw @mavenArguments
    }
    if ($LASTEXITCODE -ne 0) { throw 'Maven verify failed' }
    $null = Read-Stage1ImageRun $RecordPath

    foreach ($service in 'order-service', 'inventory-service') {
        foreach ($engine in 'surefire', 'failsafe') {
            $reports = @(Get-ChildItem "$service/target/$engine-reports" -Filter 'TEST-*.xml')
            $executed = 0
            foreach ($report in $reports) {
                $suite = ([xml](Get-Content -LiteralPath $report.FullName -Raw)).testsuite
                $executed += [int]$suite.tests - [int]$suite.skipped
            }
            if ($executed -le 0) { throw "No tests executed by $engine for $service" }
        }
    }
} finally {
    Pop-Location
}
