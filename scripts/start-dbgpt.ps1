param(
    [string]$AgentEnv = 'D:\Software Install\About Python\venvs\news-dbgpt',
    [string]$DataRoot = 'D:\Software Install\About Python\DB-GPT'
)

$ErrorActionPreference = 'Stop'
$agentScripts = Join-Path $AgentEnv 'Scripts'
$python = Join-Path $agentScripts 'python.exe'
$cli = Join-Path $agentScripts 'dbgpt.exe'
if (-not (Test-Path -LiteralPath $python) -or -not (Test-Path -LiteralPath $cli)) {
    throw "DB-GPT environment missing at $AgentEnv. Specify its location with -AgentEnv."
}
if (-not (Test-Path -LiteralPath (Join-Path $DataRoot '.dbgpt\configs\kimi.toml'))) {
    throw "Missing Kimi profile in $DataRoot\.dbgpt\configs."
}
if ([Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port -contains 5670) {
    throw 'Port 5670 is already in use. Check http://127.0.0.1:5670/ before starting another instance.'
}

# On Windows, setting NO_PROXY alone can hide system proxy settings from
# urllib. Capture the effective outbound proxies before adding exclusions.
$proxies = (& $python -c "import json, urllib.request; print(json.dumps(urllib.request.getproxies()))") | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Could not read proxy settings.' }
$localHosts = @('localhost', '127.0.0.1', '::1')
$localHosts += [Net.Dns]::GetHostAddresses([Net.Dns]::GetHostName()) |
    Where-Object AddressFamily -eq InterNetwork |
    ForEach-Object IPAddressToString

$startInfo = [Diagnostics.ProcessStartInfo]::new($cli, 'start web --profile kimi')
$startInfo.UseShellExecute = $false
$startInfo.WorkingDirectory = Join-Path $DataRoot '.dbgpt\workspace'
$childEnv = $startInfo.EnvironmentVariables
if ($proxies.http) { $childEnv['HTTP_PROXY'] = $proxies.http }
if ($proxies.https) { $childEnv['HTTPS_PROXY'] = $proxies.https }
$childEnv['NO_PROXY'] = (@($proxies.no -split ',') + $localHosts |
    Where-Object { $_ } | Select-Object -Unique) -join ','

# DB-GPT 0.8.2 uses Path.home() for file caches even with DBGPT_HOME set.
# Scope the profile and temporary files to the server process only.
$childEnv['USERPROFILE'] = $DataRoot
$childEnv['PYTHONUTF8'] = '1'
$childEnv['DBGPT_HOME'] = Join-Path $DataRoot '.dbgpt'
$childEnv['DBGPTS_HOME'] = Join-Path $DataRoot '.dbgpts'
$childEnv['DBGPTS_REPO_HOME'] = Join-Path $DataRoot '.dbgpts\repos'
$childEnv['TEMP'] = $childEnv['TMP'] = Join-Path $DataRoot 'tmp'
$server = [Diagnostics.Process]::Start($startInfo)
$server.WaitForExit()
exit $server.ExitCode
