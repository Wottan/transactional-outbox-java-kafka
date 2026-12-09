#Requires -Version 7.2
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$RunId,
    [Parameter(Mandatory)][string]$RecordPath,
    [string]$CacheDirectory,
    [switch]$NoCache
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

function Assert-Hash([string]$Path, [string]$Expected) {
    if (!(Test-Path -LiteralPath $Path -PathType Leaf) -or
        (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash -ne $Expected) {
        throw "Missing or altered input: $Path"
    }
}

. (Join-Path $PSScriptRoot 'Stage1ImageRun.ps1')

$images = Join-Path $PSScriptRoot '../infra/images'
$lockPath = Join-Path $images 'inputs.lock.json'
$inventorySha256 = (Get-FileHash -LiteralPath $lockPath).Hash
$lock = Get-Content -LiteralPath $lockPath -Raw | ConvertFrom-Json
$record = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($RecordPath)
$reservation = Join-Path ([IO.Path]::GetTempPath()) ("pub004-run-" + (Get-Stage1ImageTag postgres $RunId).Split(':')[1] + '.lock')
if (Test-Path -LiteralPath $record) { throw "Run record already exists: $record" }
if (!(Test-Path -LiteralPath (Split-Path $record) -PathType Container)) { throw 'Create the record directory first' }
$architecture = [Runtime.InteropServices.RuntimeInformation]::OSArchitecture
if ((!$IsWindows -and !$IsLinux) -or $architecture -ne 'X64' -or $lock.platform -ne 'linux/amd64') {
    throw 'Requires Windows or Linux x64 and a linux/amd64 Docker engine'
}
$engine = Invoke-Stage1Docker version --format '{{.Server.Os}}/{{.Server.Arch}}'
if ($engine -ne $lock.platform) { throw "Unsupported Docker engine platform: $engine" }

$work = Join-Path ([IO.Path]::GetTempPath()) ("pub004-inputs-" + [Guid]::NewGuid().ToString('N'))
$claim = [IO.File]::Open($reservation, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
$recordTemp = "$record.$([Guid]::NewGuid().ToString('N')).tmp"
try {
    foreach ($context in 'postgres', 'kafka') {
        Assert-Stage1TagAvailable (Get-Stage1ImageTag $context $RunId)
    }
    if (Test-Path -LiteralPath $record) { throw "Run record already exists: $record" }
    New-Item -ItemType Directory -Path $work | Out-Null
    $downloads = Join-Path $work 'downloads'
    New-Item -ItemType Directory -Path $downloads | Out-Null
    foreach ($inputFile in $lock.inputs) {
        $download = Join-Path $downloads $inputFile.sha256
        if ($CacheDirectory) {
            $cached = Join-Path $CacheDirectory $inputFile.sha256
        } else {
            $cached = $null
        }
        if ($cached -and (Test-Path -LiteralPath $cached)) {
            Copy-Item -LiteralPath $cached -Destination $download
        } else {
            Invoke-WebRequest -Uri $inputFile.source -OutFile $download -TimeoutSec 120
        }
        Assert-Hash $download $inputFile.sha256
        foreach ($context in $inputFile.contexts) {
            $destination = Join-Path (Join-Path $work $context) $inputFile.path
            New-Item -ItemType Directory -Force -Path (Split-Path $destination) | Out-Null
            Copy-Item -LiteralPath $download -Destination $destination
            Assert-Hash $destination $inputFile.sha256
        }
    }
    foreach ($file in $lock.contextFiles) {
        $source = Join-Path $images $file.path
        Assert-Hash $source $file.sha256
        Copy-Item -LiteralPath $source -Destination (Join-Path $work $file.path)
    }

    # A fresh module with no go.sum forces the official client to authenticate
    # the locked artifacts. The file proxy has no module fallback.
    $probe = Join-Path $work 'go-probe'
    New-Item -ItemType Directory -Path $probe | Out-Null
    Set-Content -LiteralPath (Join-Path $probe 'go.mod') -Value "module pub004-verification.invalid`n`ngo $($lock.goVersion)"
    $postgres = Join-Path $work 'postgres'
    $proxy = Join-Path $postgres 'proxy'
    $approved = Get-Content -LiteralPath (Join-Path $postgres 'go.sum')
    $modules = $approved | Where-Object { $_ -notmatch '/go\.mod ' }
    foreach ($line in $modules) {
        $module, $version, $sum = $line -split ' '
        $probeSum = Join-Path $probe 'go.sum'
        if (Test-Path -LiteralPath $probeSum) { Remove-Item -LiteralPath $probeSum }
        $raw = Invoke-Stage1Docker run --rm --platform $lock.platform `
            --mount "type=bind,source=$probe,target=/probe" `
            --mount "type=bind,source=$proxy,target=/proxy,readonly" `
            --workdir /probe --env GOENV=off --env GOTOOLCHAIN=local `
            --env GOPROXY=file:///proxy --env GOSUMDB=sum.golang.org `
            --env GONOSUMDB=none --env GOPRIVATE= --env GOPATH=/tmp/pub004-gopath `
            --env GOMODCACHE=/tmp/pub004-modcache `
            --entrypoint /bin/sh $lock.goBuilder -ec `
            'test "$(go env GOVERSION)" = "$1"; exec go mod download -json "$2"' `
            pub004 "go$($lock.goVersion)" "$module@$version"
        $verified = ($raw -join "`n") | ConvertFrom-Json
        if ($verified.Path -cne $module -or $verified.Version -cne $version -or
            $verified.Sum -cne $sum -or
            "$module $version/go.mod $($verified.GoModSum)" -cnotin $approved) {
            throw "Go checksum database result differs from go.sum: $module@$version"
        }
    }

    # apk add in each locked Dockerfile authenticates packages using the
    # inherited Alpine keys. Network is disabled for every build step.
    $built = [ordered]@{}
    foreach ($context in 'postgres', 'kafka') {
        $tag = Get-Stage1ImageTag $context $RunId
        $buildArgs = @('build', '--platform', $lock.platform, '--network', 'none', '--tag', $tag)
        if ($NoCache) { $buildArgs += '--no-cache' }
        Assert-Stage1TagAvailable $tag
        Invoke-Stage1Docker @buildArgs (Join-Path $work $context)
        $image = Get-Stage1ImageIdentity $tag
        $built[$context] = [ordered]@{ tag = $tag; id = $image.id; platform = $image.platform; build = 'success' }
    }
    [ordered]@{
        schemaVersion = 1
        status = 'success'
        runId = $RunId
        inventorySha256 = $inventorySha256
        preparation = @{ inputs = 'verified'; sumdb = 'verified'; noCache = [bool]$NoCache }
        images = $built
    } | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $recordTemp -Encoding utf8
    $null = Read-Stage1ImageRun $recordTemp
    [IO.File]::Move($recordTemp, $record)
    Write-Host "Preparation record: $record"
} finally {
    $claim.Dispose()
    Remove-Item -LiteralPath $reservation -Force
    if (Test-Path -LiteralPath $recordTemp) { Remove-Item -LiteralPath $recordTemp -Force }
    if (Test-Path -LiteralPath $work) { Remove-Item -LiteralPath $work -Recurse -Force }
}
