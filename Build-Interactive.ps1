$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

function Read-Default([string]$Prompt, [string]$Default) {
    $Value = Read-Host "$Prompt [$Default]"
    if ([string]::IsNullOrWhiteSpace($Value)) { return $Default }
    return $Value.Trim()
}

try {
    Write-Host "mautrix-whatsapp-call source build"
    Write-Host "The build uses Ubuntu on WSL2 and downloads pinned dependencies. Windows setup may require administrator approval and a restart."
    . (Join-Path $PSScriptRoot "bootstrap\Windows.Common.ps1")
    Assert-WindowsBuilder
    $Builder = Join-Path $HOME "mautrix-whatsapp-call-builder"
    $Distro = "mautrix-whatsapp-call-Ubuntu-22.04"
    $Registered = @(Get-WslDistributions)
    foreach ($Candidate in @($Distro, "Ubuntu-22.04")) {
        if ($Registered -contains $Candidate) {
            $Distro = $Candidate
            break
        }
    }
    $JobText = [string][Math]::Max(1, [Math]::Min(4, [Environment]::ProcessorCount))
    Write-Host "Build storage: $Builder"
    Write-Host "WSL distribution: $Distro"
    if ($Registered -contains $Distro) {
        Write-Host "Existing distribution detected. Build dependencies may be installed inside it."
    } else {
        Write-Host "A dedicated Ubuntu build distribution will be created if needed."
    }
    Write-Host "Parallel jobs: $JobText"
    if ((Read-Host "Customize build settings? [y/N]") -match "^(y|yes)$") {
        $Builder = Read-Default "Build storage directory" $Builder
        if ($Registered.Count -gt 0) { Write-Host "Registered distributions: $($Registered -join ", ")" }
        $Distro = Read-Default "Ubuntu build distribution" $Distro
        $JobText = Read-Default "Parallel build jobs (1 for low memory, 0 for automatic)" $JobText
    }
    $Output = Join-Path $Builder "dist"
    $Jobs = 0
    if (-not [int]::TryParse($JobText, [ref]$Jobs) -or $Jobs -lt 0 -or $Jobs -gt 256) {
        throw "Build jobs must be an integer between 0 and 256."
    }
    Write-Host "Runtime ZIP and checksum: $Output"
    Write-Host "Existing build dependencies will be reused. No production server is modified."
    if ((Read-Host "Start setup and build? [y/N]") -notmatch "^(y|yes)$") { exit 0 }
    & (Join-Path $PSScriptRoot "Bootstrap.ps1") -BuilderRoot $Builder -DistroName $Distro -Jobs $Jobs
    $Code = $LASTEXITCODE
    if ($Code -eq 3010) { Write-Host "Restart Windows and run the same build settings again." }
    if ($Code -eq 0) { Write-Host "Build finished. Find the runtime ZIP and checksum in $Output" }
    exit $Code
} catch {
    Write-Host "Build setup failed: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
