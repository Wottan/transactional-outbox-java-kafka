#Requires -Version 7.2

function Invoke-Stage1Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE): $($args[0])" }
}

function Get-Stage1ImageTag([string]$Image, [string]$RunId) {
    if ($RunId -cnotmatch '^[a-z0-9][a-z0-9-]{0,39}$') { throw "Invalid run ID: $RunId" }
    "pub004-stage1-${Image}:public-$RunId"
}

function Assert-Stage1TagAvailable([string]$Tag) {
    $existing = Invoke-Stage1Docker image ls --filter "reference=$Tag" --format '{{.Repository}}:{{.Tag}}'
    if ($Tag -cin @($existing)) { throw "Image tag already exists: $Tag" }
}

function Get-Stage1ImageIdentity([string]$Tag) {
    $data = Invoke-Stage1Docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' $Tag
    $id, $platform = $data -csplit ' ', 2
    if ($id -cnotmatch '^sha256:[a-f0-9]{64}$' -or $platform -cne 'linux/amd64') {
        throw "Invalid image identity or platform: $Tag"
    }
    [pscustomobject]@{ tag = $Tag; id = $id; platform = $platform }
}

function Read-Stage1ImageRun([string]$RecordPath) {
    $run = Get-Content -LiteralPath $RecordPath -Raw | ConvertFrom-Json
    $lock = Join-Path $PSScriptRoot '../infra/images/inputs.lock.json'
    if ($run.schemaVersion -ne 1 -or $run.status -cne 'success' -or
        $run.inventorySha256 -ne (Get-FileHash -LiteralPath $lock).Hash -or
        $run.preparation.inputs -cne 'verified' -or $run.preparation.sumdb -cne 'verified') {
        throw 'The preparation record does not match this checkout'
    }
    foreach ($name in 'postgres', 'kafka') {
        $tag = Get-Stage1ImageTag $name $run.runId
        $expected = $run.images.$name
        if ($expected.tag -cne $tag -or $expected.build -cne 'success') {
            throw "Invalid build result: $name"
        }
        $actual = Get-Stage1ImageIdentity $tag
        if ($actual.id -cne $expected.id -or $actual.platform -cne $expected.platform) {
            throw "Image identity changed: $tag"
        }
    }
    $run
}
