#Requires -Version 5.1
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$script = Join-Path $PSScriptRoot '../../Uninstall-PC.ps1'
$engine = (Get-Process -Id $PID).Path
$base = Join-Path ([IO.Path]::GetTempPath()) ('cleanup-test-' + [guid]::NewGuid().ToString('N'))
$downloads = Join-Path $base 'Downloads'
$release = Join-Path $downloads 'mautrix-whatsapp-call/release'
$source = Join-Path $downloads 'mautrix-whatsapp-call/source'
$unrelated = Join-Path $base 'External'
try {
    New-Item -ItemType Directory -Path $release,$source,$unrelated -Force | Out-Null
    $remove = @(
        (Join-Path $release 'mautrix-whatsapp-call-go-20261214-195409.zip'),
        (Join-Path $release 'mautrix-whatsapp-call-go-20261214-195409.zip.sha256'),
        (Join-Path $downloads 'mautrix-whatsapp-call-20261213-230109 (2).zip'),
        (Join-Path $downloads 'mautrix-whatsapp-call-upgrade-source(1).zip'),
        (Join-Path $downloads 'stage-go-connector (1).sh'),
        (Join-Path $downloads 'mautrix-whatsapp-call-activation.zip'),
        (Join-Path $downloads 'mautrix-whatsapp-call-bot-discovery.zip'),
        (Join-Path $downloads 'mautrix-whatsapp-call-route-gaps.zip'),
        (Join-Path $release 'mautrix-whatsapp-call-installer-update.zip')
    )
    $keep = @(
        (Join-Path $source 'mautrix-whatsapp-call-20261213-230109.zip'),
        (Join-Path $unrelated 'outside.txt'),
        (Join-Path $downloads 'mautrix-whatsapp-call-documentation.zip'),
        (Join-Path $release 'notes.txt')
    )
    foreach ($file in ($remove + $keep)) { Set-Content -LiteralPath $file -Value test }
    $extracted = Join-Path $release 'mautrix-whatsapp-call-go-20261214-195409'
    New-Item -ItemType Directory -Path $extracted | Out-Null

    $preview = & $engine -NoProfile -File $script -DownloadsDirectory $downloads
    if ($LASTEXITCODE -ne 0 -or ($preview -join "\n") -notmatch 'PREVIEW') { throw "Preview failed: $preview" }
    foreach ($file in $remove) { if (-not (Test-Path -LiteralPath $file)) { throw "Preview removed $file" } }

    $whatIf = & $engine -NoProfile -File $script -DownloadsDirectory $downloads -Apply -WhatIf
    if ($LASTEXITCODE -ne 0 -or ($whatIf -join [Environment]::NewLine) -notmatch ('(?m)^Matched files: ' + $remove.Count + '\s*$')) { throw "WhatIf failed: $whatIf" }
    foreach ($file in $remove) { if (-not (Test-Path -LiteralPath $file)) { throw "WhatIf removed $file" } }

    $apply = & $engine -NoProfile -File $script -DownloadsDirectory $downloads -Apply
    if ($LASTEXITCODE -ne 0) { throw "Apply failed: $apply" }
    foreach ($file in $remove) { if (Test-Path -LiteralPath $file) { throw "Apply missed $file" } }
    foreach ($file in ($keep + $extracted)) { if (-not (Test-Path -LiteralPath $file)) { throw "Apply removed protected candidate $file" } }

    if ($PSVersionTable.PSEdition -eq 'Core' -and [IO.Path]::DirectorySeparatorChar -eq '/') {
        $linked = Join-Path $base LinkedDownloads
        New-Item -ItemType SymbolicLink -Path $linked -Target $downloads | Out-Null
        $previousError = $ErrorActionPreference
        try {
            $ErrorActionPreference = 'Continue'
            $linkResult = & $engine -NoProfile -File $script -DownloadsDirectory $linked -Apply 2>&1
        } finally { $ErrorActionPreference = $previousError }
        if ($LASTEXITCODE -eq 0 -or ($linkResult -join "\n") -notmatch 'redirected path') { throw "Directory link was not refused: $linkResult" }
    }
    Write-Host 'Windows cleanup entry-point regression fixture: PASS'
} finally {
    if (Test-Path -LiteralPath $base) { Remove-Item -LiteralPath $base -Recurse -Force }
}
