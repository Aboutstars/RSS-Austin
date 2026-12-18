[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string]$KafkaHome,
    [Parameter(Mandatory)] [string]$RedisServer,
    [string]$CompareTo
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../..')).Path
if ((Get-Location).Path -ne $root) { throw 'Run Invoke-Demo.ps1 from the rss_austin project root.' }

function Write-Json([string]$Path, $Value) {
    [IO.File]::WriteAllText($Path, ($Value | ConvertTo-Json -Depth 10), [Text.UTF8Encoding]::new($false))
}

$kafka = (Resolve-Path -LiteralPath $KafkaHome).Path
foreach ($item in @('libs/kafka_2.13-4.3.2.jar','libs/kafka-tools-4.3.2.jar')) {
    if (!(Test-Path -LiteralPath (Join-Path $kafka $item) -PathType Leaf)) {
        throw "KafkaHome must be a Kafka 4.3.2 distribution; missing $item."
    }
}
$redis = Get-Item -LiteralPath $RedisServer
if ($redis.PSIsContainer -or $redis.Name -ne 'redis-server.exe' -or $redis.VersionInfo.FileVersion -ne '5.0.14') {
    throw 'RedisServer must identify the Windows Redis 5.0.14 redis-server.exe.'
}
$maven = (Get-Command mvn.cmd -CommandType Application | Select-Object -First 1).Source
$mvnInfo = (& $maven -version | Out-String)
if ($LASTEXITCODE -ne 0 -or $mvnInfo -notmatch 'Apache Maven ([0-9]+\.[0-9]+\.[0-9]+)' -or $mvnInfo -notmatch 'Java version: 17[.,]') {
    throw 'Maven must run with JDK 17. Check mvn -version and JAVA_HOME.'
}
$mavenVersion = [regex]::Match($mvnInfo,'Apache Maven ([0-9]+\.[0-9]+\.[0-9]+)').Groups[1].Value
$jdkVersion = [regex]::Match($mvnInfo,'Java version: ([^,\r\n]+)').Groups[1].Value
$evidence = Join-Path $PSScriptRoot 'evidence'
[void][IO.Directory]::CreateDirectory($evidence)
$runId = [Guid]::NewGuid().ToString('D')
$directory = Join-Path $evidence $runId

$previous = $null
$previousPath = $null
if ($CompareTo) {
    $previousPath = (Resolve-Path -LiteralPath $CompareTo).Path
    $previousFile = Get-Item -LiteralPath $previousPath
    if ($previousFile.Name -ne 'run.json' -or $previousFile.Directory.Parent.FullName -ne $evidence -or
        $previousFile.Directory.Attributes.HasFlag([IO.FileAttributes]::ReparsePoint) -or
        $previousFile.Attributes.HasFlag([IO.FileAttributes]::ReparsePoint)) {
        throw 'CompareTo must be a run.json in a completed run directory under docs/ch14/evidence.'
    }
    $previous = Get-Content -Raw -Encoding UTF8 -LiteralPath $previousPath | ConvertFrom-Json
    if ($previous.status -ne 'PASSED' -or !$previous.runId -or $previous.runId -ne $previousFile.Directory.Name -or
        $previous.firstMessageId -cne ($previous.runId + '-a')) {
        throw 'CompareTo must identify the explicitly selected, successful first run.'
    }
}

$lock = [IO.File]::Open((Join-Path $evidence '.demo.lock'), 'OpenOrCreate', 'ReadWrite', 'None')
$vars = @('RSS_DEMO_RUN_ID','RSS_DEMO_KAFKA_HOME','RSS_DEMO_REDIS_SERVER','RSS_DEMO_PREVIOUS_ID')
$old = @{}
foreach ($name in $vars) { $old[$name] = [Environment]::GetEnvironmentVariable($name, 'Process') }
$settled = $false
$finalExit = 1
try {
    [void][IO.Directory]::CreateDirectory($directory)
    $manifest = Join-Path $directory 'run.json'
    $run = [ordered]@{
        runId=$runId; status='RUNNING'; firstMessageId="$runId-a"
        startedUtc=[DateTimeOffset]::UtcNow.ToString('o')
        versions=[ordered]@{ powerShell=$PSVersionTable.PSVersion.ToString(); maven=$mavenVersion; java=$jdkVersion; kafka='4.3.2'; redis='5.0.14' }
        kafkaHome=$kafka; redisServer=$redis.FullName
        compareTo=$previousPath
    }
    Write-Json $manifest $run
    Write-Host "CH14 RUN_DIR=$directory"
    Write-Host 'Registered resources will appear in live.json. To stop, create stop.request in this exact directory.'
    $env:RSS_DEMO_RUN_ID = $runId
    $env:RSS_DEMO_KAFKA_HOME = $kafka
    $env:RSS_DEMO_REDIS_SERVER = $redis.FullName
    [Environment]::SetEnvironmentVariable('RSS_DEMO_PREVIOUS_ID', $(if($previous){$previous.firstMessageId}else{$null}), 'Process')

    $begin = [DateTime]::UtcNow
    & $maven -pl austin-web -am verify '-Pdemo-it' | Out-Host
    $mavenExit = $LASTEXITCODE
    $reportRoot = Join-Path $root 'austin-web/target/ch14-failsafe-reports'
    $xml = 'TEST-com.rssaustin.push.consumer.LocalDemoIT.xml'
    $summary = 'failsafe-summary.xml'
    $copyTo = Join-Path $directory 'local-reports'
    $copied = @()
    foreach ($file in @($xml,$summary)) {
        $source = Join-Path $reportRoot $file
        if ((Test-Path -LiteralPath $source -PathType Leaf) -and (Get-Item -LiteralPath $source).LastWriteTimeUtc -ge $begin) {
            [void][IO.Directory]::CreateDirectory($copyTo)
            Copy-Item -LiteralPath $source -Destination $copyTo
            $copied += $file
        }
    }

    $checked = $false
    if ($copied.Count -eq 2) {
        [xml]$report = Get-Content -Raw -LiteralPath (Join-Path $copyTo $xml)
        [xml]$totals = Get-Content -Raw -LiteralPath (Join-Path $copyTo $summary)
        $suite = $report.testsuite
        $checked = [int]$suite.tests -eq 1 -and [int]$suite.errors -eq 0 -and [int]$suite.failures -eq 0 -and
            [int]$suite.skipped -eq 0 -and @($suite.testcase).Count -eq 1 -and $suite.testcase.name -eq 'runFourCases' -and
            [int]$totals.'failsafe-summary'.completed -eq 1 -and [int]$totals.'failsafe-summary'.failures -eq 0 -and
            [int]$totals.'failsafe-summary'.errors -eq 0 -and [int]$totals.'failsafe-summary'.skipped -eq 0
    }
    $executionPath = Join-Path $directory 'execution.json'
    $execution = if (Test-Path -LiteralPath $executionPath) { Get-Content -Raw -Encoding UTF8 -LiteralPath $executionPath | ConvertFrom-Json }
    $run.mavenExit = $mavenExit
    $run.finishedUtc = [DateTimeOffset]::UtcNow.ToString('o')
    $run.reports = $copied
    $run.execution = $execution
    $snapshots = @('A','B','C','D' | Where-Object { Test-Path -LiteralPath (Join-Path $directory "$_.json") })
    if ($mavenExit -eq 0 -and $checked -and $snapshots.Count -eq 4 -and $execution.runId -eq $runId -and
        $execution.assertionsPassed -and $execution.cleanupComplete -and !$execution.stopObserved) {
        $run.status = 'PASSED'
        $finalExit = 0
    } elseif ($mavenExit -ne 0 -and $execution.runId -eq $runId -and $execution.stopObserved -and $execution.cleanupComplete) {
        $run.status = 'STOPPED'
    } else {
        $run.status = 'FAILED'
    }
    Write-Json $manifest $run
    $settled = $true
    Write-Host "CH14 $($run.status) run=$runId snapshots=$($snapshots.Count) Maven=$mavenExit reports=$($copied.Count)"
} finally {
    if (!$settled -and [IO.Directory]::Exists($directory)) {
        [IO.File]::WriteAllText((Join-Path $directory 'stop.request'), '')
    }
    foreach ($name in $vars) { [Environment]::SetEnvironmentVariable($name, $old[$name], 'Process') }
    $lock.Dispose()
}
exit $finalExit
