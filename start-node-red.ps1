# start-node-red.ps1 - loads the project's .env file, then starts Node-RED.
#     powershell -ExecutionPolicy Bypass -File .\start-node-red.ps1

$envFile = Join-Path $PSScriptRoot ".env"
if (-not (Test-Path $envFile)) {
    Write-Error ".env not found at $envFile. Copy .env.example to .env and fill it in."
    exit 1
}

# 1) Read .env line by line and set each NAME=value for this process only.
$loaded = @()
foreach ($raw in Get-Content $envFile) {
    $line = $raw.Trim()

    # skip blank lines, comments and lines without a name before "="
    if ($line -eq "" -or $line.StartsWith("#") -or $line.IndexOf("=") -lt 1) { continue }

    $i     = $line.IndexOf("=")
    $name  = $line.Substring(0, $i).Trim()
    $value = $line.Substring($i + 1).Trim()

    # remove surrounding quotes, if any
    if ($value -match '^(["''])(.*)\1$') { $value = $Matches[2] }

    # .env wins over any old value already set on this PC
    [Environment]::SetEnvironmentVariable($name, $value, "Process")
    $loaded += $name
}

# 2) Stop early if a required value is missing or still a placeholder.
$required = "NODE1","NODE2","NODE3","ID_NODE1","ID_NODE2","ID_NODE3","DHARA_NODE","BROKER","TOPIC","EMAIL","PASSWORD"
$bad = $required | Where-Object {
    $v = [Environment]::GetEnvironmentVariable($_, "Process")
    -not $v -or $v -like "*PASTE*"
}
if ($bad) {
    Write-Error "Missing or placeholder values in .env for: $($bad -join ', ')"
    exit 1
}

# 3) Show the names that were loaded (never the values), then start Node-RED.
Write-Host "Loaded $($loaded.Count) settings from .env (names only): $($loaded -join ', ')"
Set-Location $PSScriptRoot
node-red