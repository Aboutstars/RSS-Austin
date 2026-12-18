param([switch]$Xxl)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
function Check-Native { if ($LASTEXITCODE -ne 0) { throw "Command failed: $LASTEXITCODE" } }
if ($Xxl) {
    if (-not (Test-Path .env)) { throw 'Copy .env.example to .env and configure placeholders first.' }
    Get-Content .env | ForEach-Object {
        if ($_ -match '^([A-Z][A-Z0-9_]*)=(.*)$') { [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process') }
    }
    if (-not $env:XXL_ADMIN_HOST_PORT) { $env:XXL_ADMIN_HOST_PORT='18080' }
    if (-not $env:MYSQL_HOST_PORT) { $env:MYSQL_HOST_PORT='13306' }
    if (-not $env:XXL_EXECUTOR_ADDRESS) { $env:XXL_EXECUTOR_ADDRESS='http://host.docker.internal:9999/' }
    foreach ($name in @('MYSQL_ROOT_PASSWORD','RSS_MYSQL_PASSWORD','XXL_DB_PASSWORD','XXL_ADMIN_PASSWORD','XXL_ACCESS_TOKEN')) {
        $value = [Environment]::GetEnvironmentVariable($name, 'Process')
        if ($value -notmatch '^[A-Za-z0-9_-]{12,}$' -or $value -like 'CHANGE_ME*') { throw "Set a local value for $name (12+ letters/digits/_/-)." }
    }
    $env:XXL_JOB_ENABLED='true'
    $env:XXL_ADMIN_ADDRESSES="http://127.0.0.1:$($env:XXL_ADMIN_HOST_PORT)/xxl-job-admin"
    $env:RSS_DB_URL="jdbc:mysql://127.0.0.1:$($env:MYSQL_HOST_PORT)/rss_austin?serverTimezone=Asia/Shanghai"
    $env:RSS_DB_USER=$env:RSS_MYSQL_USER
    $env:RSS_DB_PASSWORD=$env:RSS_MYSQL_PASSWORD
    docker compose up -d --wait; Check-Native
}
Push-Location frontend
try { npm ci; Check-Native; npm run build; Check-Native } finally { Pop-Location }
mvn -B '-DskipTests' package; Check-Native
java -jar austin-web/target/austin-web-0.0.1-SNAPSHOT.jar; Check-Native
