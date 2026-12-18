param(
    [Parameter(Mandatory)][int]$Port,
    [Parameter(Mandatory)][ValidateSet('REALTIME','SUMMARY')][string]$Type,
    [Parameter(Mandatory)][string]$Id,
    [switch]$Invalid
)
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Net.Http
$receiver = 'demo@example.invalid'
if ($Invalid) { $receiver += ',other@example.invalid' }
$json = @{
    messageId=$Id; templateId=1001; channel='EMAIL'; messageType=$Type
    receiver=$receiver; subject='RSS test'; body="Line one`nLine two"
} | ConvertTo-Json -Compress
$handler = [System.Net.Http.HttpClientHandler]::new()
$handler.AllowAutoRedirect = $false
$handler.UseProxy = $false
$client = [System.Net.Http.HttpClient]::new($handler)
$client.Timeout = [TimeSpan]::FromSeconds(15)
$content = [System.Net.Http.StringContent]::new($json,[Text.Encoding]::UTF8,'application/json')
try {
    $start = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    $response = $client.PostAsync("http://127.0.0.1:$Port/send",$content).GetAwaiter().GetResult()
    $end = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    $body = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult() | ConvertFrom-Json
    [Console]::OutputEncoding = [Text.Encoding]::UTF8
    [ordered]@{start=$start;end=$end;code=[int]$response.StatusCode;body=$body} | ConvertTo-Json -Compress
} finally {
    if ($response) { $response.Dispose() }
    $content.Dispose()
    $client.Dispose()
}