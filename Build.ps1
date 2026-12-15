[CmdletBinding()]
param(
    [string]$DistroName = "",
    [string]$Source = "",
    [string]$OutputRoot = "",
    [ValidateNotNullOrEmpty()][string]$LinuxUser = "root",
    [ValidateRange(1,32)][int]$Jobs = 3,
    [switch]$InstallBuildDependencies
)
$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest
if (-not $Source) { $Source = $PSScriptRoot }
$Source = [IO.Path]::GetFullPath($Source)
. (Join-Path $Source 'bootstrap\Windows.Common.ps1')

function ConvertToBuilderPath([string]$Path) {
    $Full = [IO.Path]::GetFullPath($Path)
    if ($Full -notmatch '^[A-Za-z]:\\') { throw "Use a local Windows drive path: $Full" }
    $Result = @(& wsl.exe -d $DistroName --user $LinuxUser --exec wslpath -a -u $Full)
    $Code = $LASTEXITCODE
    if ($Code -ne 0 -or $Result.Count -ne 1) { throw "Could not resolve $Full in $DistroName (exit $Code)." }
    $Unix = $Result[0].Replace([string][char]0, '').Trim()
    if (-not $Unix.StartsWith('/')) { throw "The WSL path for $Full is invalid." }
    return $Unix
}

try {
    Assert-WindowsBuilder -RequireWsl
    $Registered = @(Get-WslDistributions)
    if (-not $DistroName) {
        $Preferred = @('Ubuntu-24.04','Ubuntu-22.04','Ubuntu','Debian') +
            @($Registered | Where-Object { $_ -match '^(?:Ubuntu|Debian|mautrix-whatsapp-call)' })
        foreach ($Candidate in ($Preferred | Select-Object -Unique)) {
            if (($Registered -contains $Candidate) -and (Test-WslBuildDistribution -DistroName $Candidate)) {
                $DistroName = $Candidate
                break
            }
        }
    }
    if (-not $DistroName -or ($Registered -notcontains $DistroName) -or -not (Test-WslBuildDistribution -DistroName $DistroName)) {
        throw 'No working Ubuntu or Debian WSL2 installation is selected. No new distribution was created.'
    }
    if (-not $OutputRoot) { $OutputRoot = Join-Path (Get-DefaultProjectRoot) 'release' }
    $CheckoutWsl = ConvertToBuilderPath $Source
    $ReleaseWsl = ConvertToBuilderPath $OutputRoot

    $BuildArgs = @('-d', $DistroName, '--user', $LinuxUser, '--exec', 'env', "MAUTRIX_WHATSAPP_GO_BUILD_JOBS=$Jobs", "MAUTRIX_WHATSAPP_GO_WINDOWS_SOURCE=$CheckoutWsl")
    if ($InstallBuildDependencies) { $BuildArgs += 'MAUTRIX_WHATSAPP_GO_INSTALL_DEPS=1' }
    $BuildArgs += @('bash', "$CheckoutWsl/build/build.sh", $ReleaseWsl)
    & wsl.exe @BuildArgs
    $Result = $LASTEXITCODE
    if ($Result -ne 0) { exit $Result }
    Write-Host 'WINDOWS BUILD: PASS'
    exit 0
}
catch {
    Write-Host "WINDOWS BUILD FAILED: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
