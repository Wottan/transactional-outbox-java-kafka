#Requires -Version 7.2
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$RecordPath,
    [Parameter(Mandatory)][string]$EvidenceDirectory,
    [ValidateSet(3)][int]$OrderCount = 3
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
. (Join-Path $PSScriptRoot 'Stage1ImageRun.ps1')
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$RecordPath = (Resolve-Path -LiteralPath $RecordPath).Path
New-Item -ItemType Directory -Force -Path $EvidenceDirectory | Out-Null
$EvidenceDirectory = (Resolve-Path -LiteralPath $EvidenceDirectory).Path
$run = Read-Stage1ImageRun $RecordPath
$scanSummaryPath = Join-Path $EvidenceDirectory 'trivy-summary.json'
if (!(Test-Path -LiteralPath $scanSummaryPath)) { throw 'CI Trivy summary is required before distributed scenarios.' }
$scanSummary = Get-Content -LiteralPath $scanSummaryPath -Raw | ConvertFrom-Json
foreach ($name in 'postgres','kafka') {
    if ($scanSummary.images.$name.status -cne 'scanned' -or
        $scanSummary.images.$name.imageId -cne $run.images.$name.id) {
        throw "$name image identity is not the image scanned by Trivy in this run."
    }
}
$project = "pub004-stage5-$($run.runId)"
$envPath = Join-Path ([IO.Path]::GetTempPath()) "pub004-$($run.runId).env"
$compose = @('compose', '--project-name', $project, '--env-file', $envPath,
    '-f', (Join-Path $root 'infra/docker-compose.yml'),
    '-f', (Join-Path $root 'infra/docker-compose.security-candidate.yml'))
$orderProcess = $null
$inventoryProcess = $null
$blockerBackendPid = $null
$composeStarted = $false
$result = [ordered]@{
    status = 'running'; runId = $run.runId; project = $project; orderCount = $OrderCount
    postgresImageId = $null; kafkaImageId = $null; p05 = $null; p06 = $null; p11 = 'executed-by-failsafe'
    p13 = $null; cleanup = 'pending'; error = $null
    trivyReports = @{postgres=(Get-FileHash (Join-Path $EvidenceDirectory 'postgres-trivy.json')).Hash.ToLowerInvariant();
        kafka=(Get-FileHash (Join-Path $EvidenceDirectory 'kafka-trivy.json')).Hash.ToLowerInvariant()}
}

function Invoke-Docker([string[]]$Arguments, [string]$LogName, [switch]$AllowFailure) {
    $out = & docker @Arguments 2>&1
    $code = $LASTEXITCODE
    if ($LogName) { $out | Out-File -LiteralPath (Join-Path $EvidenceDirectory $LogName) -Append -Encoding utf8 }
    if ($code -ne 0 -and !$AllowFailure) { throw "docker $($Arguments[0]) failed with exit $code ($LogName)" }
    return (($out | Out-String).Trim())
}

function Invoke-Psql([string]$Database, [string]$Sql) {
    Invoke-Docker ($compose + @('exec', '-T', 'postgres', 'psql', '-X', '-qAt', '--no-password', '--username=postgres', "--dbname=$Database", "--command=$Sql")) 'stage5-psql.log'
}

function Wait-Until([scriptblock]$Condition, [string]$Description, [int]$Seconds = 60) {
    $until = [DateTime]::UtcNow.AddSeconds($Seconds)
    do {
        if (& $Condition) { return }
        Start-Sleep -Milliseconds 250
    } while ([DateTime]::UtcNow -lt $until)
    throw "Timed out after ${Seconds}s waiting for $Description"
}

function Start-OrderProcess {
    $saved = @{}
    foreach ($name in $script:envNames) { $saved[$name] = [Environment]::GetEnvironmentVariable($name, 'Process') }
    try {
        $env:ORDERS_DB_URL = $script:ordersUrl
        $env:ORDERS_DB_RUNTIME_PASSWORD = $script:passwords.ORDERS_DB_RUNTIME_PASSWORD
        $env:ORDERS_DB_MIGRATOR_PASSWORD = $script:passwords.ORDERS_DB_MIGRATOR_PASSWORD
        $env:KAFKA_BOOTSTRAP_SERVERS = $script:kafkaBootstrap
        $sequence = [Guid]::NewGuid().ToString('N')
        $java = Join-Path $env:JAVA_HOME 'bin/java'
        if ($IsWindows) { $java += '.exe' }
        $start = @{FilePath=$java; ArgumentList=@('-jar',('"' + $script:orderJar + '"')); WorkingDirectory=$script:root; PassThru=$true;
            RedirectStandardOutput=(Join-Path $script:EvidenceDirectory "order-$sequence.out.log");
            RedirectStandardError=(Join-Path $script:EvidenceDirectory "order-$sequence.err.log")}
        if ($IsWindows) { $start.WindowStyle = 'Hidden' }
        Start-Process @start
    } finally {
        foreach ($name in $script:envNames) {
            if ($null -eq $saved[$name]) { Remove-Item "Env:$name" -ErrorAction SilentlyContinue }
            else { [Environment]::SetEnvironmentVariable($name, $saved[$name], 'Process') }
        }
    }
}

function Start-InventoryProcess {
    $saved = @{}
    foreach ($name in $script:envNames) { $saved[$name] = [Environment]::GetEnvironmentVariable($name, 'Process') }
    try {
        $env:INVENTORY_DB_URL = $script:inventoryUrl
        $env:INVENTORY_DB_RUNTIME_PASSWORD = $script:passwords.INVENTORY_DB_RUNTIME_PASSWORD
        $env:INVENTORY_DB_MIGRATOR_PASSWORD = $script:passwords.INVENTORY_DB_MIGRATOR_PASSWORD
        $env:KAFKA_BOOTSTRAP_SERVERS = $script:kafkaBootstrap
        $sequence = [Guid]::NewGuid().ToString('N')
        $java = Join-Path $env:JAVA_HOME 'bin/java'
        if ($IsWindows) { $java += '.exe' }
        $start = @{FilePath=$java; ArgumentList=@('-jar',('"' + $script:inventoryJar + '"')); WorkingDirectory=$script:root; PassThru=$true;
            RedirectStandardOutput=(Join-Path $script:EvidenceDirectory "inventory-$sequence.out.log");
            RedirectStandardError=(Join-Path $script:EvidenceDirectory "inventory-$sequence.err.log")}
        if ($IsWindows) { $start.WindowStyle = 'Hidden' }
        Start-Process @start
    } finally {
        foreach ($name in $script:envNames) {
            if ($null -eq $saved[$name]) { Remove-Item "Env:$name" -ErrorAction SilentlyContinue }
            else { [Environment]::SetEnvironmentVariable($name, $saved[$name], 'Process') }
        }
    }
}

function Get-OrderRows([string]$OrderId) {
    Invoke-Psql 'orders_db' "SELECT o.order_id, o.correlation_id, e.event_id, e.correlation_id, e.status, e.published_topic, e.published_partition, e.published_offset FROM orders_app.orders o JOIN orders_app.outbox_events e ON e.aggregate_id=o.order_id WHERE o.order_id='$OrderId'"
}

function Get-RelayAttempt([string]$EventId) {
    [int](Invoke-Psql 'orders_db' "SELECT attempt_count FROM orders_app.outbox_events WHERE event_id='$EventId'")
}

function Get-BarrierBackendPid {
    Invoke-Psql 'orders_db' "SELECT a.pid FROM pg_stat_activity a JOIN pg_locks l ON l.pid=a.pid WHERE l.locktype='advisory' AND l.objid=424242 AND l.granted AND a.wait_event='PgSleep' LIMIT 1"
}

function Get-RelayBarrierBackendPid {
    Invoke-Psql 'orders_db' "SELECT a.pid FROM pg_stat_activity a WHERE a.wait_event_type='Lock' AND a.wait_event='advisory' AND ltrim(a.query) LIKE 'UPDATE orders_app.outbox_events%' AND EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid=ANY(pg_blocking_pids(a.pid)) AND l.locktype='advisory' AND l.objid=424242 AND l.granted) LIMIT 1"
}

function Get-InventoryRow([string]$EventId) {
    Invoke-Psql 'inventory_db' "SELECT aggregate_id, event_id, correlation_id, outcome, first_topic, first_partition, first_offset FROM inventory_app.processed_order_events WHERE event_id='$EventId'"
}

try {
    $javaExecutable = if ($IsWindows) { 'bin/java.exe' } else { 'bin/java' }
    if (!$env:JAVA_HOME -or !(Test-Path (Join-Path $env:JAVA_HOME $javaExecutable))) { throw 'Approved JDK must be available through JAVA_HOME.' }
    $script:envNames = @('ORDERS_DB_URL','ORDERS_DB_RUNTIME_PASSWORD','ORDERS_DB_MIGRATOR_PASSWORD','INVENTORY_DB_URL','INVENTORY_DB_RUNTIME_PASSWORD','INVENTORY_DB_MIGRATOR_PASSWORD','KAFKA_BOOTSTRAP_SERVERS')
    $script:passwords = [ordered]@{
        POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N')
        ORDERS_DB_RUNTIME_PASSWORD = [Guid]::NewGuid().ToString('N')
        ORDERS_DB_MIGRATOR_PASSWORD = [Guid]::NewGuid().ToString('N')
        INVENTORY_DB_RUNTIME_PASSWORD = [Guid]::NewGuid().ToString('N')
        INVENTORY_DB_MIGRATOR_PASSWORD = [Guid]::NewGuid().ToString('N')
        PUB004_POSTGRES_IMAGE = $run.images.postgres.tag
        PUB004_KAFKA_IMAGE = $run.images.kafka.tag
        POSTGRES_HOST_PORT = '35432'; KAFKA_HOST_PORT = '39092'
    }
    $lines = foreach ($key in $script:passwords.Keys) { "$key=$($script:passwords[$key])" }
    [IO.File]::WriteAllLines($envPath, [string[]]$lines, [Text.UTF8Encoding]::new($false))
    Invoke-Docker ($compose + @('config', '--quiet')) 'stage5-compose-config.log' | Out-Null
    $composeStarted = $true
    Invoke-Docker ($compose + @('up','-d','--pull','never','--no-build','--wait','--wait-timeout','120','postgres','kafka')) 'stage5-compose-up.log' | Out-Null
    foreach ($service in 'postgres','kafka') {
        $id = (Invoke-Docker ($compose + @('ps','-q',$service)) 'stage5-compose-ids.log').Trim()
        $actual = (Invoke-Docker @('inspect','--format','{{.Image}}',$id) 'stage5-image-ids.log').Trim()
        $expected = $run.images.$service.id
        if ($actual -cne $expected) { throw "$service container image differs from the prepared run" }
        $result["${service}ImageId"] = $actual
    }
    Invoke-Docker ($compose + @('up','-d','--pull','never','--no-build','postgres-bootstrap','kafka-bootstrap')) 'stage5-bootstrap.log' | Out-Null
    foreach ($service in 'postgres-bootstrap','kafka-bootstrap') {
        $id = (Invoke-Docker ($compose + @('ps','-aq',$service)) 'stage5-bootstrap-ids.log').Trim()
        Wait-Until { (& docker inspect --format '{{.State.Status}}:{{.State.ExitCode}}' $id 2>$null).Trim() -eq 'exited:0' } "$service exit 0" 90
        $expected = if ($service -eq 'postgres-bootstrap') { $run.images.postgres.id } else { $run.images.kafka.id }
        if ((Invoke-Docker @('inspect','--format','{{.Image}}',$id) 'stage5-bootstrap-image-ids.log').Trim() -cne $expected) {
            throw "$service used an image different from the scanned preparation run."
        }
    }
    Invoke-Psql 'inventory_db' "ALTER DATABASE orders_db SET client_connection_check_interval = '100ms'" | Out-Null
    $connectionCheckInterval = (Invoke-Psql 'orders_db' 'SHOW client_connection_check_interval').Trim()
    if ($connectionCheckInterval -cne '100ms') { throw "Unexpected orders_db client_connection_check_interval: $connectionCheckInterval" }
    Set-Content -LiteralPath (Join-Path $EvidenceDirectory 'p05-client-connection-check-interval.txt') -Value $connectionCheckInterval
    $script:root = $root
    $script:EvidenceDirectory = $EvidenceDirectory
    $script:ordersUrl = 'jdbc:postgresql://127.0.0.1:35432/orders_db'
    $script:inventoryUrl = 'jdbc:postgresql://127.0.0.1:35432/inventory_db'
    $script:kafkaBootstrap = '127.0.0.1:39092'
    $script:orderJar = (Resolve-Path (Join-Path $root 'order-service/target/order-service-0.1.0-SNAPSHOT.jar')).Path
    $script:inventoryJar = (Resolve-Path (Join-Path $root 'inventory-service/target/inventory-service-0.1.0-SNAPSHOT.jar')).Path
    $orderProcess = Start-OrderProcess
    $inventoryProcess = Start-InventoryProcess
    Wait-Until { try { (Invoke-RestMethod 'http://127.0.0.1:38081/actuator/health' -TimeoutSec 2).status -eq 'UP' } catch { $false } } 'order-service health' 60
    Wait-Until { try { (Invoke-RestMethod 'http://127.0.0.1:38082/actuator/health' -TimeoutSec 2).status -eq 'UP' } catch { $false } } 'inventory-service health' 60
    Invoke-Psql 'inventory_db' "INSERT INTO inventory_app.inventory_stock(sku,available_units,updated_at) VALUES ('LAB-A',100,statement_timestamp())" | Out-Null

    $quantities = @(1,2,1)
    if ($OrderCount -ne $quantities.Count) { throw 'Approved P13 procedure fixes N=3 with quantities 1,2,1.' }
    $beforeOrders = [int](Invoke-Psql 'orders_db' 'SELECT count(*) FROM orders_app.orders')
    $beforeOutbox = [int](Invoke-Psql 'orders_db' 'SELECT count(*) FROM orders_app.outbox_events')
    $beforeMarkers = [int](Invoke-Psql 'inventory_db' 'SELECT count(*) FROM inventory_app.processed_order_events')
    $beforeStock = [int](Invoke-Psql 'inventory_db' "SELECT available_units FROM inventory_app.inventory_stock WHERE sku='LAB-A'")
    $p13 = [Collections.Generic.List[object]]::new()
    foreach ($quantity in $quantities) {
        $body = @{ items = @(@{sku='LAB-A'; quantity=$quantity}) } | ConvertTo-Json -Compress
        $created = Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:38081/api/v1/orders' -ContentType 'application/json' -Body $body -TimeoutSec 10
        if ($created.status -ne 'CREATED') { throw 'P13 order creation did not return CREATED.' }
        $orderId = [string]$created.orderId
        Wait-Until { [bool](Get-OrderRows $orderId) } "P13 order and outbox rows $orderId" 30
        Wait-Until { (Get-OrderRows $orderId) -match '\|PUBLISHED\|' } "P13 published outbox $orderId" 90
        $orderFields = (Get-OrderRows $orderId) -split '\|'
        $eventId = $orderFields[2]
        Wait-Until { [bool](Get-InventoryRow $eventId) } "P13 processed event $eventId" 60
        $marker = (Get-InventoryRow $eventId) -split '\|'
        if ($orderFields[1] -cne $orderFields[3] -or $orderFields[0] -cne $marker[0] -or $eventId -cne $marker[1] -or
            $orderFields[3] -cne $marker[2] -or $orderFields[4] -cne 'PUBLISHED' -or $marker[3] -cne 'APPLIED' -or
            $orderFields[5] -cne $marker[4] -or $orderFields[6] -cne $marker[5] -or $orderFields[7] -cne $marker[6]) {
            throw "P13 order/outbox/consumer correlation mismatch for $orderId"
        }
        $p13.Add(@{orderId=$orderFields[0]; orderCorrelationId=$orderFields[1]; eventId=$eventId; outboxCorrelationId=$orderFields[3];
            outboxStatus=$orderFields[4]; topic=$orderFields[5]; partition=[int]$orderFields[6]; offset=[long]$orderFields[7];
            processedCorrelationId=$marker[2]; outcome=$marker[3]; firstTopic=$marker[4]; firstPartition=[int]$marker[5]; firstOffset=[long]$marker[6]; quantity=$quantity})
    }
    $afterOrders = [int](Invoke-Psql 'orders_db' 'SELECT count(*) FROM orders_app.orders')
    $afterOutbox = [int](Invoke-Psql 'orders_db' 'SELECT count(*) FROM orders_app.outbox_events')
    $afterMarkers = [int](Invoke-Psql 'inventory_db' 'SELECT count(*) FROM inventory_app.processed_order_events')
    $afterStock = [int](Invoke-Psql 'inventory_db' "SELECT available_units FROM inventory_app.inventory_stock WHERE sku='LAB-A'")
    if (($afterOrders-$beforeOrders) -ne 3 -or ($afterOutbox-$beforeOutbox) -ne 3 -or ($afterMarkers-$beforeMarkers) -ne 3 -or ($beforeStock-$afterStock) -ne 4) { throw 'P13 exact N=3 count or stock delta failed.' }

    $replay = $p13[0]
    $encoded = Invoke-Psql 'orders_db' "SELECT encode(envelope,'base64') FROM orders_app.outbox_events WHERE event_id='$($replay.eventId)'"
    $payload = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded.Trim()))
    $replayLine = "$($replay.orderId)|$payload"
    $beforeReplayStock = $afterStock
    $producerArgs = $compose + @('exec','-T','kafka','/opt/kafka/bin/kafka-console-producer.sh','--bootstrap-server','kafka:9092','--topic','orders.created.v1','--property','parse.key=true','--property','key.separator=|')
    $replayLine | & docker @producerArgs 2>&1 | Out-File -LiteralPath (Join-Path $EvidenceDirectory 'stage5-replay-producer.log') -Encoding utf8
    if ($LASTEXITCODE -ne 0) { throw 'P13 duplicate event replay could not be published.' }
    $duplicateLogPattern = "Inventory eventId=$([regex]::Escape($replay.eventId))\s+correlationId=\S+\s+outcome=DUPLICATE(?:\s|$)"
    Wait-Until { Select-String -Path (Join-Path $EvidenceDirectory 'inventory-*.out.log') -Pattern $duplicateLogPattern -Quiet } 'consumer duplicate outcome for the replayed eventId' 60
    if ([int](Invoke-Psql 'inventory_db' "SELECT count(*) FROM inventory_app.processed_order_events WHERE event_id='$($replay.eventId)'") -ne 1 -or
        [int](Invoke-Psql 'orders_db' 'SELECT count(*) FROM orders_app.orders') -ne $afterOrders -or
        [int](Invoke-Psql 'orders_db' 'SELECT count(*) FROM orders_app.outbox_events') -ne $afterOutbox -or
        [int](Invoke-Psql 'inventory_db' 'SELECT count(*) FROM inventory_app.processed_order_events') -ne $afterMarkers -or
        [int](Invoke-Psql 'inventory_db' "SELECT available_units FROM inventory_app.inventory_stock WHERE sku='LAB-A'") -ne $beforeReplayStock) { throw 'P13 replay duplicated a row or inventory effect.' }
    $result.p13 = @{n=3; quantities=$quantities; baseline=@{orders=$beforeOrders;outbox=$beforeOutbox;processed=$beforeMarkers;stock=$beforeStock};
        final=@{orders=$afterOrders;outbox=$afterOutbox;processed=$afterMarkers;stock=$afterStock};rows=@($p13); replayEventId=$replay.eventId; replayMarkerCount=1; replayStockUnchanged=$true}

    Invoke-Psql 'orders_db' @"
CREATE FUNCTION orders_app.stage5_hold_after_broker_ack() RETURNS trigger LANGUAGE plpgsql AS `$body`$
BEGIN
 IF OLD.status='IN_FLIGHT' AND NEW.status='PUBLISHED' THEN
  PERFORM pg_advisory_xact_lock(424242);
 END IF;
 RETURN NEW;
END
`$body`$;
CREATE TRIGGER stage5_hold_after_broker_ack BEFORE UPDATE ON orders_app.outbox_events FOR EACH ROW EXECUTE FUNCTION orders_app.stage5_hold_after_broker_ack();
"@ | Out-Null
    Invoke-Docker ($compose + @('exec','-d','-T','postgres','psql','-X','-qAt','--username=postgres','--dbname=orders_db','--command','SELECT pg_advisory_lock(424242); SELECT pg_sleep(180)')) 'p05-barrier-start.log' | Out-Null
    Wait-Until { [bool](Get-BarrierBackendPid) } 'P05 PostgreSQL session holding the barrier' 15
    $blockerBackendPid = [int](Get-BarrierBackendPid)
    $stockBeforeCrashEvent = [int](Invoke-Psql 'inventory_db' "SELECT available_units FROM inventory_app.inventory_stock WHERE sku='LAB-A'")
    $body = @{items=@(@{sku='LAB-A';quantity=1})} | ConvertTo-Json -Compress
    $crashOrder = Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:38081/api/v1/orders' -ContentType 'application/json' -Body $body -TimeoutSec 10
    $crashRows = (Get-OrderRows ([string]$crashOrder.orderId)) -split '\|'
    $crashEventId = $crashRows[2]
    Wait-Until { [bool](Get-RelayBarrierBackendPid) } 'P05 relay transaction blocked after broker ACK' 15
    $relayBackendPid = [int](Get-RelayBarrierBackendPid)
    $relayBackendBeforeCrash = (Invoke-Psql 'orders_db' "SELECT pid||'|'||state||'|'||wait_event_type||'|'||wait_event FROM pg_stat_activity WHERE pid=$relayBackendPid").Trim()
    if (!$relayBackendBeforeCrash) { throw 'P05 relay SQL backend disappeared before the process crash.' }
    $preCrash = (Get-OrderRows ([string]$crashOrder.orderId)) -split '\|'
    if ($preCrash[4] -cne 'IN_FLIGHT' -or (Get-RelayAttempt $crashEventId) -ne 1) { throw 'P05 outbox row was not recoverable after its first claim.' }
    Stop-Process -Id $orderProcess.Id -Force
    Wait-Process -Id $orderProcess.Id -Timeout 10 -ErrorAction SilentlyContinue
    $orderProcess.Refresh()
    if (!$orderProcess.HasExited) { throw 'P05 relay process did not terminate after the forced stop.' }
    $orderProcess = $null
    Wait-Until { [int](Invoke-Psql 'orders_db' "SELECT count(*) FROM pg_stat_activity WHERE pid=$relayBackendPid") -eq 0 } 'P05 relay SQL backend termination and transaction rollback after OS process death' 20
    $afterCrash = (Get-OrderRows ([string]$crashOrder.orderId)) -split '\|'
    if ($afterCrash[4] -cne 'IN_FLIGHT' -or $afterCrash[5] -or $afterCrash[6] -or $afterCrash[7] -or (Get-RelayAttempt $crashEventId) -ne 1) {
        throw 'P05 relay transaction did not roll back to the committed recoverable IN_FLIGHT state.'
    }
    @{relayBackendPid=$relayBackendPid;relayBackendBeforeCrash=$relayBackendBeforeCrash;relayProcessExited=$true;
        relayBackendTerminated=$true;outboxStatusAfterRollback=$afterCrash[4];publishedTopicAfterRollback=$afterCrash[5];
        publishedPartitionAfterRollback=$afterCrash[6];publishedOffsetAfterRollback=$afterCrash[7];attemptCountAfterRollback=1;
        clientConnectionCheckInterval=$connectionCheckInterval} |
        ConvertTo-Json -Depth 4 | Set-Content -LiteralPath (Join-Path $EvidenceDirectory 'p05-relay-rollback.json')
    Invoke-Psql 'orders_db' "SELECT pg_terminate_backend($blockerBackendPid)" | Out-Null
    $blockerBackendPid = $null
    Wait-Until { (Invoke-Psql 'orders_db' "SELECT (lease_until <= statement_timestamp())::int FROM orders_app.outbox_events WHERE event_id='$crashEventId'") -eq '1' } 'P05 measured lease expiration' 70
    $orderProcess = Start-OrderProcess
    Wait-Until { try { (Invoke-RestMethod 'http://127.0.0.1:38081/actuator/health' -TimeoutSec 2).status -eq 'UP' } catch { $false } } 'restarted relay health' 45
    Wait-Until { ((Get-OrderRows ([string]$crashOrder.orderId)) -split '\|')[4] -eq 'PUBLISHED' -and ((Get-OrderRows ([string]$crashOrder.orderId)) -split '\|')[6] -ne '' } 'P05 lease reclaim and successful publication' 90
    $crashFinal = (Get-OrderRows ([string]$crashOrder.orderId)) -split '\|'
    $attempts = Get-RelayAttempt $crashEventId
    if ($attempts -ne 2) { throw "P05 expected exactly two relay claims after one process crash, got $attempts." }
    Wait-Until { [int](Invoke-Psql 'inventory_db' "SELECT count(*) FROM inventory_app.processed_order_events WHERE event_id='$crashEventId'") -eq 1 } 'P05 single inventory marker after duplicate publication' 60
    $stockAfterCrashEvent = [int](Invoke-Psql 'inventory_db' "SELECT available_units FROM inventory_app.inventory_stock WHERE sku='LAB-A'")
    if ($stockAfterCrashEvent -ne ($stockBeforeCrashEvent - 1)) { throw 'P05 duplicate publication caused other than one inventory decrement.' }
    $recordsArgs = $compose + @('exec','-T','kafka','/opt/kafka/bin/kafka-console-consumer.sh','--bootstrap-server','kafka:9092','--topic','orders.created.v1','--from-beginning','--timeout-ms','5000','--max-messages','100','--property','print.key=true','--property','print.partition=true','--property','print.offset=true')
    $recordOutput = & docker @recordsArgs 2>&1
    $recordExit = $LASTEXITCODE
    $recordOutput | Out-File -LiteralPath (Join-Path $EvidenceDirectory 'p05-p06-broker-records.log') -Encoding utf8
    if ($recordExit -notin @(0,1)) { throw "P05/P06 broker inspection failed with exit $recordExit." }
    $duplicates = @($recordOutput | Where-Object { $_ -match [regex]::Escape($crashEventId) })
    if ($attempts -ne 2 -or $duplicates.Count -ne 2) { throw 'P05/P06 expected exactly two broker records for the eventId.' }
    $recordOffsets = @($duplicates | ForEach-Object { if ($_ -match 'offset\s*[:=]\s*(\d+)') { [long]$Matches[1] } else { throw 'P05/P06 output omitted a parseable Kafka offset.' } })
    $normalized = @($duplicates | ForEach-Object { $_ -replace 'offset\s*[:=]\s*\d+', 'offset=<value>' })
    if ($normalized[0] -cne $normalized[1]) { throw 'P05/P06 duplicate records differ in key, partition, or envelope.' }
    if ($recordOffsets[0] -eq $recordOffsets[1]) { throw 'P05/P06 duplicate records must have distinct Kafka offsets.' }
    if ($crashFinal[5] -cne 'orders.created.v1' -or [long]$crashFinal[7] -ne $recordOffsets[1]) {
        throw 'P05 Outbox final metadata does not match the second broker publication.'
    }
    $result.p05 = @{orderId=$crashOrder.orderId;eventId=$crashEventId;stateBeforeCrash=$preCrash[4];stateAfterRecovery=$crashFinal[4];attemptCount=$attempts;processKilled=$true;leaseExpired=$true}
    $result.p06 = @{eventId=$crashEventId;matchingRecords=$duplicates.Count;partitionAndKeyAndEnvelopeIdentical=$true;offsets=$recordOffsets;inventoryDecrement=$stockBeforeCrashEvent-$stockAfterCrashEvent}

    $result.status = 'PASS'
} catch {
    $result.status = 'FAIL'; $result.error = $_.Exception.Message
    try { Invoke-Docker ($compose + @('logs','--no-color')) 'stage5-compose.log' -AllowFailure | Out-Null } catch {}
} finally {
    if ($blockerBackendPid -and $composeStarted) { try { Invoke-Psql 'orders_db' "SELECT pg_terminate_backend($blockerBackendPid)" | Out-Null } catch {} }
    foreach ($process in @($orderProcess,$inventoryProcess)) {
        if ($null -ne $process) { try { Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue; Wait-Process -Id $process.Id -Timeout 10 -ErrorAction SilentlyContinue } catch {} }
    }
    if ($composeStarted) { try { Invoke-Docker ($compose + @('logs','--no-color')) 'stage5-compose.log' -AllowFailure | Out-Null; Invoke-Docker ($compose + @('stop','--timeout','30')) 'stage5-compose-stop.log' -AllowFailure | Out-Null; $result.cleanup='own-compose-project-stopped; volumes-preserved' } catch { $result.cleanup="cleanup-error: $($_.Exception.Message)" } }
    Remove-Item -LiteralPath $envPath -Force -ErrorAction SilentlyContinue
    $result | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $EvidenceDirectory 'stage5-scenarios.json') -Encoding utf8
}
if ($result.status -ne 'PASS') { throw "Stage 5 distributed scenarios failed: $($result.error)" }
