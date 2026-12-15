$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$Repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
foreach ($Script in Get-ChildItem -Path $Repo -Recurse -Filter '*.ps1' -File) {
    $Tokens = $null
    $Errors = $null
    [void][System.Management.Automation.Language.Parser]::ParseFile($Script.FullName, [ref]$Tokens, [ref]$Errors)
    if ($Errors.Count -gt 0) { throw "Cannot parse $($Script.FullName): $Errors" }
}

$Work = Join-Path ([IO.Path]::GetTempPath()) ('bridge wrapper fixture ' + [guid]::NewGuid())
New-Item -ItemType Directory -Path (Join-Path $Work 'bootstrap') -Force | Out-Null
try {
    Copy-Item -LiteralPath (Join-Path $Repo 'Build.ps1') -Destination $Work
    @'
function Assert-WindowsBuilder { param([switch]$RequireWsl) }
function Get-WslDistributions { "stale-Ubuntu"; "Ubuntu-24.04"; "Debian" }
function Test-WslBuildDistribution { param([string]$DistroName) return $DistroName -eq "Debian" }
function Get-DefaultProjectRoot { Join-Path $env:FIXTURE_HOME 'Downloads\mautrix-whatsapp-call' }
function wsl.exe {
    if ($args -contains 'wslpath') {
        $last = $args[-1].Replace('\', '/').Substring(2)
        "/mnt/c$last"
        $global:LASTEXITCODE = 0
        return
    }
    if ($args -contains 'bash') {
        $args | ConvertTo-Json -Compress | Set-Content (Join-Path $env:FIXTURE_HOME 'args.json')
        $global:LASTEXITCODE = [int]$env:FIXTURE_BUILD_EXIT
        return
    }
    throw 'Unexpected WSL operation'
}
'@ | Set-Content -Encoding UTF8 (Join-Path $Work 'bootstrap\Windows.Common.ps1')
    $env:FIXTURE_HOME = $Work
    foreach ($Code in @(0, 21)) {
        $env:FIXTURE_BUILD_EXIT = [string]$Code
        & (Join-Path $PSHOME 'powershell.exe') -NoProfile -ExecutionPolicy Bypass -File (Join-Path $Work 'Build.ps1')
        if ($LASTEXITCODE -ne $Code) { throw "Build wrapper lost exit code $Code" }
        $Arguments = Get-Content -Raw (Join-Path $Work 'args.json') | ConvertFrom-Json
        $Source = '/mnt/c' + $Work.Replace('\', '/').Substring(2)
        if ($Arguments[1] -ne 'Debian' -or $Arguments[-3] -ne 'bash' -or
            $Arguments[-2] -ne "$Source/build/build.sh" -or
            $Arguments[-1] -ne "$Source/Downloads/mautrix-whatsapp-call/release" -or
            $Arguments -notcontains "MAUTRIX_WHATSAPP_GO_WINDOWS_SOURCE=$Source") {
            throw "Incorrect checkout, Downloads path or existing distribution: $Arguments"
        }
    }
    Write-Host 'Windows wrapper fixture: PASS'
} finally {
    Remove-Item Env:FIXTURE_HOME, Env:FIXTURE_BUILD_EXIT -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath $Work -Recurse -Force
}

# The last fixture intentionally returns a nonzero native exit code.
exit 0
