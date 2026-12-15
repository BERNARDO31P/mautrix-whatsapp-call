#Requires -Version 5.1
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [string]$DownloadsDirectory = (Join-Path $HOME 'Downloads'),
    [switch]$Apply,
    [ValidatePattern('^[^\x00-\x1f-][^\x00-\x1f]*$')][string]$DistroName,
    [switch]$WslRoot
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Get-SafeDirectory([string]$Path) {
    if (-not (Test-Path -LiteralPath $Path)) { return }
    $dir = Get-Item -LiteralPath $Path -Force
    for ($item = $dir; $null -ne $item; $item = $item.Parent) {
        if (-not ($item -is [System.IO.DirectoryInfo]) -or
            ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw "Refusing a non-directory or redirected path: $($item.FullName)"
        }
    }
    $dir
}

if ($WslRoot -and -not $DistroName) { throw '-WslRoot requires -DistroName.' }
if ($DistroName) {
    $wsl = Get-Command wsl.exe -CommandType Application
    $helper = Join-Path $PSScriptRoot 'build/cleanup-wsl-scratch.sh'
    if (-not (Test-Path -LiteralPath $helper -PathType Leaf)) { throw "Missing companion helper: $helper" }
    $wslArgs = @('-d', $DistroName)
    if ($WslRoot) { $wslArgs += @('--user', 'root') }
    $translated = @(& $wsl.Source @wslArgs --exec wslpath -a -u $helper)
    if ($LASTEXITCODE -ne 0 -or $translated.Count -ne 1) { throw 'Could not access the selected WSL distribution.' }
    $wslHelper = $translated[0].Replace([string][char]0, '').Trim()
    if (-not $wslHelper.StartsWith('/')) { throw 'Could not translate the WSL helper path.' }
    $mode = '--preview'
    if ($Apply -and $PSCmdlet.ShouldProcess($DistroName, 'Remove verified project build scratch in WSL')) {
        $mode = '--apply'
    }
    & $wsl.Source @wslArgs --exec bash $wslHelper $mode
    if ($LASTEXITCODE -ne 0) { throw 'WSL cleanup stopped; see the error above.' }
}

$downloads = Get-SafeDirectory $DownloadsDirectory
if ($null -eq $downloads) { throw "Downloads directory not found: $DownloadsDirectory" }
$project = Join-Path $downloads.FullName 'mautrix-whatsapp-call'
$release = Get-SafeDirectory (Join-Path $project 'release')
$releaseName = '^mautrix-whatsapp-call-(?:go-)?[0-9]{8}-[0-9]{6}(?: \([0-9]+\))?\.zip(?:\.sha256)?$'
$updateName = '^mautrix-whatsapp-call-(?:source-update|build-update|upstream-update|upgrade-source|preparation-update|discovery-diagnostics|discovery-report|store-discovery|route-review|activation|bot-discovery|route-gaps|installer-update)(?: ?\([0-9]+\))?\.zip(?:\.sha256)?$'
$legacyName = '^(?:mautrix-[a-z]+[0-9]+-update|mautrix-whatsapp-call-builder|mautrix-upgrade-sources-[0-9]{8}-[0-9]{6}-[a-f0-9]{8})$'
$stageName = '^stage-go-connector(?: \([0-9]+\))?\.sh$'
$roots = @($downloads)
if ($null -ne $release) { $roots += $release }

Write-Host $(if ($Apply) { 'DELETE MODE' } else { 'PREVIEW (nothing deleted)' })
$count = 0
foreach ($root in $roots) {
    foreach ($item in (Get-ChildItem -LiteralPath $root.FullName -Force | Sort-Object Name)) {
        if ($item.Name -notmatch $releaseName -and $item.Name -notmatch $updateName -and $item.Name -notmatch $stageName) {
            if ($item.Name -match $legacyName) { Write-Host "PRESERVE (review separately): $($item.FullName)" }
            continue
        }
        if (-not ($item -is [System.IO.FileInfo]) -or
            ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            Write-Warning "Skipping non-file or redirected path: $($item.FullName)"
            continue
        }
        $count++
        if (-not $Apply) {
            Write-Host "WOULD REMOVE: $($item.FullName) ($($item.Length) bytes)"
        } elseif ($PSCmdlet.ShouldProcess($item.FullName, 'Remove generated project file')) {
            $null = Get-SafeDirectory $root.FullName
            $candidate = Get-Item -LiteralPath $item.FullName -Force
            if (-not ($candidate -is [System.IO.FileInfo]) -or
                ($candidate.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                throw "The candidate changed after discovery: $($item.FullName)"
            }
            Remove-Item -LiteralPath $candidate.FullName -Force -ErrorAction Stop
            Write-Host "REMOVED: $($candidate.FullName)"
        }
    }
}
$oldBuilder = Join-Path $HOME 'mautrix-whatsapp-call-builder'
if (Test-Path -LiteralPath $oldBuilder) { Write-Host "PRESERVE (may contain a registered WSL disk): $oldBuilder" }
Write-Host "Matched files: $count"
Write-Host "Preserved: source checkout, extracted directories, WSL distributions, Go downloads and dependencies, and server state."
