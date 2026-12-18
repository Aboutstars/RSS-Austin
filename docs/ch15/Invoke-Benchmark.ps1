#requires -Version 7.0
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$KafkaHome,
    [Parameter(Mandatory)][string]$RedisServer
)
$ErrorActionPreference='Stop'
$PSNativeCommandUseErrorActionPreference=$false
$root=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../..')).Path
if ((Get-Location).Path -ne $root) { throw 'Start from the rss_austin project root.' }
$watch=[Diagnostics.Stopwatch]::StartNew()
$begin=[DateTimeOffset]::UtcNow
$k=(Resolve-Path -LiteralPath $KafkaHome).Path
foreach($lib in 'libs/kafka_2.13-4.3.2.jar','libs/kafka-tools-4.3.2.jar'){
    if(!(Test-Path -LiteralPath (Join-Path $k $lib) -PathType Leaf)){throw "Kafka 4.3.2 is required: missing $lib"}
}
$r=Get-Item -LiteralPath $RedisServer
if($r.Name -ne 'redis-server.exe' -or $r.VersionInfo.FileVersion -ne '5.0.14'){throw 'Windows Redis 5.0.14 is required.'}
$mvn=(Get-Command mvn.cmd -CommandType Application|Select-Object -First 1).Source
$versions=(& $mvn -version | Out-String)
if($LASTEXITCODE -ne 0 -or $versions -notmatch 'Java version: 17[.,]'){throw 'Maven must use JDK 17.'}

$base=Join-Path $PSScriptRoot 'evidence'
[void][IO.Directory]::CreateDirectory($base)
$mutex=[IO.File]::Open((Join-Path $base '.bench.lock'),'OpenOrCreate','ReadWrite','None')
$id=[guid]::NewGuid().ToString('D')
$run=Join-Path $base $id
[void][IO.Directory]::CreateDirectory($run)
$manifest=[ordered]@{
    id=$id; startedUtc=$begin.ToString('o'); powerShell=$PSVersionTable.PSVersion.ToString()
    versions=$versions.Trim(); kafka='4.3.2'; redis='5.0.14'
    cpu=(Get-CimInstance Win32_Processor | Select-Object -ExpandProperty Name)
    memoryBytes=(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory
}
$proc=$null
$out=$null
$err=$null
$exitCode=1
$verified=$false
function Save-Manifest {
    [IO.File]::WriteAllText((Join-Path $run 'manifest.json'),($manifest|ConvertTo-Json -Depth 12),[Text.UTF8Encoding]::new($false))
}
function Request-Stop {
    [IO.File]::WriteAllText((Join-Path $run 'stop.request'),'')
}
Save-Manifest
Write-Host "CH15 BATCH_DIR=$run"
try {
    $psi=[Diagnostics.ProcessStartInfo]::new()
    $psi.FileName=(Get-Process -Id $PID).Path
    $psi.WorkingDirectory=$root
    $psi.UseShellExecute=$false
    $psi.CreateNoWindow=$true
    $psi.RedirectStandardOutput=$true
    $psi.RedirectStandardError=$true
    foreach($part in @('-NoProfile','-NonInteractive','-Command',@'
$PSNativeCommandUseErrorActionPreference=$false
& mvn.cmd -pl austin-web -am verify '-Pbench-it' '-Dtest=ConsumerPoolsTests,PartitionConsumerTests' '-Dsurefire.failIfNoSpecifiedTests=false'
exit $LASTEXITCODE
'@)){[void]$psi.ArgumentList.Add($part)}
    $psi.Environment['RSS_BENCH_ID']=$id
    $psi.Environment['RSS_BENCH_KAFKA']=$k
    $psi.Environment['RSS_BENCH_REDIS']=$r.FullName
    $psi.Environment['RSS_BENCH_UNTIL']=$begin.AddMinutes(35).ToUnixTimeMilliseconds().ToString([Globalization.CultureInfo]::InvariantCulture)
    $proc=[Diagnostics.Process]::Start($psi)
    $out=[IO.File]::Create((Join-Path $run 'maven.log'))
    $err=[IO.File]::Create((Join-Path $run 'maven-errors.log'))
    $copyOut=$proc.StandardOutput.BaseStream.CopyToAsync($out)
    $copyErr=$proc.StandardError.BaseStream.CopyToAsync($err)
    while (!$proc.WaitForExit(750)) {
        if ($watch.Elapsed.TotalSeconds -ge 2080 -and !$manifest.stopRequested) {
            $manifest.stopRequested='BATCH_BUDGET'
            Request-Stop
        }
        if ($watch.Elapsed.TotalSeconds -ge 2099) {
            $manifest.watchdog='OWNED_CHILD_TREE_TERMINATED'
            $proc.Kill($true)
            break
        }
    }
    if(!$proc.WaitForExit(1000)){throw 'Owned build did not exit by the observation deadline.'}
    [void][Threading.Tasks.Task]::WaitAll(@($copyOut,$copyErr),2000)
    $manifest.mavenExit=$proc.ExitCode
    $reports=Join-Path $root 'austin-web/target/ch15-failsafe-reports'
    $dest=Join-Path $run 'local-reports'
    $names='TEST-com.rssaustin.push.consumer.IsolationBenchmarkIT.xml','failsafe-summary.xml'
    foreach($name in $names){
        $file=Join-Path $reports $name
        if ((Test-Path -LiteralPath $file -PathType Leaf) -and (Get-Item -LiteralPath $file).LastWriteTimeUtc -ge $begin.UtcDateTime) {
            [void][IO.Directory]::CreateDirectory($dest)
            Copy-Item -LiteralPath $file -Destination $dest
        }
    }
    $actualTest=Join-Path $dest $names[0]
    $summary=Join-Path $dest $names[1]
    if((Test-Path -LiteralPath $actualTest) -and (Test-Path -LiteralPath $summary)){
        [xml]$x=Get-Content -Raw -LiteralPath $actualTest
        [xml]$totals=Get-Content -Raw -LiteralPath $summary
        $s=$x.testsuite
        $sum=$totals.'failsafe-summary'
        $verified= $s.testcase.name -eq 'fixedBatch' -and [int]$s.tests -eq 1 -and [int]$s.failures -eq 0 -and
            [int]$s.errors -eq 0 -and [int]$s.skipped -eq 0 -and [int]$sum.completed -eq 1
    }
    $result=Join-Path $run 'batch-result.json'
    if(Test-Path -LiteralPath $result){$manifest.benchmark=Get-Content -Raw -Encoding UTF8 -LiteralPath $result|ConvertFrom-Json}
    if($proc.ExitCode -eq 0 -and $verified -and $manifest.benchmark.result -eq 'COMPLETE' -and $manifest.benchmark.resourcesClosed){
        $exitCode=0
    }
} finally {
    if($proc -and !$proc.HasExited){
        Request-Stop
        if(!$proc.WaitForExit([Math]::Max(0,[int][Math]::Min(19000,2099000-$watch.ElapsedMilliseconds)))){
            $proc.Kill($true)
            $manifest.watchdog='OWNED_CHILD_TREE_TERMINATED'
        }
    }
    if($out){$out.Dispose()}
    if($err){$err.Dispose()}
    $manifest.finishedUtc=[DateTimeOffset]::UtcNow.ToString('o')
    $manifest.elapsedMs=$watch.ElapsedMilliseconds
    $manifest.actualTestVerified=$verified
    $manifest.exit=$exitCode
    Save-Manifest
    $mutex.Dispose()
    Write-Host "CH15 exit=$exitCode evidence=$run"
}
exit $exitCode
