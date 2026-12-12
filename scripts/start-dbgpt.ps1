# Use the project's dedicated DB-GPT environment.
$ErrorActionPreference = 'Stop'
$agentScripts = Join-Path $env:USERPROFILE 'venvs/news-dbgpt/Scripts'
$python = Join-Path $agentScripts 'python.exe'
$cli = Join-Path $agentScripts 'dbgpt.exe'

# On Windows, setting NO_PROXY alone can hide system proxy settings from
# urllib. Capture the effective outbound proxies before adding exclusions.
$proxies = (& $python -c "import json, urllib.request; print(json.dumps(urllib.request.getproxies()))") | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Could not read proxy settings.' }
$saved = @{}
foreach ($name in 'HTTP_PROXY', 'HTTPS_PROXY', 'NO_PROXY') {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}
try {
    if ($proxies.http) { $env:HTTP_PROXY = $proxies.http }
    if ($proxies.https) { $env:HTTPS_PROXY = $proxies.https }
    $localHosts = @('localhost', '127.0.0.1', '::1')
    $localHosts += [Net.Dns]::GetHostAddresses([Net.Dns]::GetHostName()) |
        Where-Object AddressFamily -eq InterNetwork |
        ForEach-Object IPAddressToString
    $env:NO_PROXY = (@($proxies.no -split ',') + $localHosts |
        Where-Object { $_ } | Select-Object -Unique) -join ','
    & $cli start web --profile kimi
    $result = $LASTEXITCODE
} finally {
    foreach ($name in $saved.Keys) {
        [Environment]::SetEnvironmentVariable($name, $saved[$name], 'Process')
    }
}
exit $result
