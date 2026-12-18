#requires -Version 7.0
[CmdletBinding()]
param([Parameter(Mandatory)][string]$RunDirectory)
$ErrorActionPreference='Stop'
$root=(Resolve-Path -LiteralPath $RunDirectory).Path
function Read-Json([string]$path) {
    Get-Content -LiteralPath $path -Raw -Encoding UTF8 | ConvertFrom-Json
}
function Read-Rows([string]$path) {
    Get-Content -LiteralPath $path -Encoding UTF8 | ForEach-Object { $_ | ConvertFrom-Json }
}
function Rank([object[]]$values,[double]$p) {
    if(!$values.Count){return $null}
    $ordered=@($values|Sort-Object)
    return $ordered[[int][Math]::Ceiling($p*$ordered.Count)-1]
}
function SameValue($x,$y) {
    if($null -eq $x -or $null -eq $y){return ($null -eq $x -and $null -eq $y)}
    return [Math]::Abs([double]$x-[double]$y) -lt 0.000001
}
function Median([object[]]$values) {
    if(!$values.Count){return $null}
    $x=@($values|Sort-Object)
    $i=[int][Math]::Floor($x.Count/2)
    if($x.Count%2 -eq 1){return $x[$i]}
    return ($x[$i-1]+$x[$i])/2.0
}
$chosen=@('probe-B','probe-C','1.1-A','1.2-B','1.3-C','2.1-B','2.2-C','2.3-A','3.1-C','3.2-A','3.3-B')
$byName=@{}
$batch=if(Test-Path -LiteralPath (Join-Path $root 'batch-result.json')){Read-Json (Join-Path $root 'batch-result.json')}
foreach($slot in $chosen){
    $dir=Join-Path $root $slot
    $file=Join-Path $dir 'config.json'
    if(!(Test-Path -LiteralPath $file)){
        $byName[$slot]=[ordered]@{slot=$slot;status='NOT_RUN';reason=$batch.result}
        continue
    }
    $c=Read-Json $file
    $all=@(Read-Rows (Join-Path $dir 'samples.jsonl'))
    $key=@{}
    foreach($r in $all){if($key.ContainsKey($r.id)){throw "Duplicate sample row in $slot"};$key[$r.id]=$true}
    if($null -eq $c.startMs){
        $byName[$slot]=[ordered]@{slot=$slot;status=$c.status;sent=$c.sent;peakHttp=$c.peakHttp;durationMs=$c.durationMs}
        continue
    }
    $S=[long]$c.startMs;$E=[long]$c.endMs;$D=[long]$c.cutoffMs;$dNano=[long]$c.cutoffNano
    $T=[long]$c.tNano
    $physical=@($all|Where-Object { $null -ne $_.acceptedAt })
    $finish=@($all|Where-Object { $null -ne $_.firstSuccessMs -and $_.firstSuccessMs -ge $S -and $_.firstSuccessMs -lt $E })
    $warmCarry=@($finish|Where-Object { $null -ne $_.acceptedAt -and $_.acceptedAt -lt $S })
    $rt=@($physical|Where-Object { $_.type -eq 'REALTIME' -and $_.acceptedAt -ge $S -and $_.acceptedAt -lt $E })
    $eligible=@($rt|Where-Object { $null -ne $_.firstSuccessMs -and $_.firstSuccessMs -lt $D -and $_.firstSuccessNs -lt $dNano })
    $late=@($rt|Where-Object { $null -ne $_.firstSuccessMs -and ($_.firstSuccessMs -ge $D -or $_.firstSuccessNs -ge $dNano) })
    $unknown=@($all|Where-Object { $_.httpOutcome -eq 'UNKNOWN' })
    $unknownWritten=@($unknown|Where-Object { $_.brokerRecords -gt 0 })
    $ignored=@($all|Where-Object { $null -eq $_.sentNs })
    $unconsumed=@($physical|Where-Object { $null -eq $_.pollOffset })
    $unfinished=@($rt | Where-Object { ($null -eq $_.firstSuccessNs -or $_.firstSuccessNs -ge $dNano) -and
        ($null -eq $_.outcomeNs -or $_.outcomeNs -ge $dNano) })
    $p99=Rank @($eligible|ForEach-Object { [long]$_.firstSuccessMs-[long]$_.acceptedAt }) .99
    $tps=$finish.Count/(($E-$S)/1000.0)
    $timing=@{}
    foreach($phase in 'WARM','STEADY'){
        $diff=@($all|Where-Object { $_.phase -eq $phase -and $null -ne $_.sentNs }|ForEach-Object {
            ([long]$_.sentNs-$T-[long]$_.slotMs*1000000)/1000000.0
        })
        $timing[$phase]=[ordered]@{emitted=$diff.Count; early=@($diff|Where-Object {$_ -lt 0}).Count;
            p95=(Rank @($diff|ForEach-Object {[Math]::Abs($_)}) .95)}
    }
    if(!(SameValue $p99 $c.metrics.realtimeP99) -or !(SameValue $tps $c.metrics.tps) -or
        !(SameValue $timing.STEADY.p95 $c.metrics.STEADYEmitP95) -or $rt.Count -ne $c.metrics.realtimeAccepted -or
        $eligible.Count -ne $c.metrics.realtimeSuccess){throw "Independent recomputation disagrees for $slot"}

    $coverage=if($rt.Count){$eligible.Count/[double]$rt.Count}else{0}
    $state=@{}
    foreach($kind in 'FILTERED','POOL_REJECTED','FAILED','UNKNOWN','POOL_WAIT_FAILURE','EXECUTION_OR_COMMIT_FAILED'){
        $state[$kind]=@($all|Where-Object outcome -eq $kind).Count
    }
    $byName[$slot]=[ordered]@{
        slot=$slot; status=$c.status; mode=$c.mode; valid=($c.status -eq 'OBSERVED')
        sent=$c.sent; omitted=$ignored.Count; peakHttp=$c.peakHttp; durationMs=$c.durationMs; drainMillis=$c.drainMillis
        broker=$physical.Count; brokerComplete=$c.brokerComplete; unconsumed=$unconsumed.Count
        httpUnknown=$unknown.Count; httpUnknownWritten=$unknownWritten.Count
        httpAccepted=@($all|Where-Object httpOutcome -eq 'ACCEPTED').Count
        httpRejected=@($all|Where-Object httpOutcome -eq 'REJECTED').Count
        realtimeAccepted=$rt.Count; realtimeSuccess=$eligible.Count; coverage=$coverage
        realtimeRank=$(if($eligible.Count){[int][Math]::Ceiling(.99*$eligible.Count)}); realtimeP99=$p99
        late=$late.Count; unfinished=$unfinished.Count
        tps=$tps; successfulFinish=$finish.Count; fromPreheat=$warmCarry.Count
        realtimeFinish=@($finish|Where-Object type -eq 'REALTIME').Count
        summaryFinish=@($finish|Where-Object type -eq 'SUMMARY').Count
        firstSuccessRepeatCount=($all|Measure-Object repeatedSuccesses -Sum).Sum
        duplicateBroker=@($all|Where-Object brokerRecords -gt 1).Count
        enough=($eligible.Count -ge 150 -and $coverage -ge .95)
        outcomes=$state; emission=$timing; overlappingPairs=$c.overlappingPairs
    }
}
$pairs=@()
for($i=1;$i -le 3;$i++){
    $B=$byName[@($chosen|Where-Object {$_ -like "$i.*-B"})[0]]
    $C=$byName[@($chosen|Where-Object {$_ -like "$i.*-C"})[0]]
    $comparable=$B.valid -and $C.valid -and $B.enough -and $C.enough -and $B.overlappingPairs -ge 3 -and
        $B.emission.STEADY.p95 -le 20 -and $C.emission.STEADY.p95 -le 20 -and
        [Math]::Abs($B.emission.STEADY.p95-$C.emission.STEADY.p95) -le 10
    $pairs+=[ordered]@{block=$i;b=$B.slot;c=$C.slot;comparable=[bool]$comparable;
        delta=$(if($comparable){$C.realtimeP99-$B.realtimeP99})}
}
$deltas=@($pairs|Where-Object comparable|ForEach-Object delta)
[ordered]@{batch=$batch;rounds=@($chosen|ForEach-Object {$byName[$_]});pairs=$pairs;
    comparable=$deltas.Count;medianDelta=(Median $deltas);
    deltaRange=$(if($deltas.Count){@(($deltas|Measure-Object -Minimum).Minimum,($deltas|Measure-Object -Maximum).Maximum)});
    capacity600='NOT_MEASURED'}|ConvertTo-Json -Depth 14
