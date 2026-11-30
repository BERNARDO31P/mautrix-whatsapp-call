# Building and publishing a runtime release

Most operators should download a prebuilt runtime and follow the [installation guide](../deployment/mautrix-whatsapp-call/INSTALLATION.md). This page is for maintainers. See [BUILD.md](BUILD.md) for toolchain pins and [UPDATING.md](UPDATING.md) for source/dependency changes.

## Prepare and build

Clone the repository:

```powershell
git clone "https://github.com/BERNARDO31P/mautrix-whatsapp-call.git"
cd mautrix-whatsapp-call
```

On Windows, double-click `Run.cmd`. On Debian or Ubuntu, run `bash build-guided.sh`. For unattended builds and custom toolchain settings, see [BUILD.md](BUILD.md).

Do not commit build caches, binaries or `dist/`.

Release builds run the tests and use a verified source snapshot. Check `git status` before building.

The build produces a timestamped Linux AMD64 ZIP and sibling checksum under `dist/`. The CI `source-check` workflow is a source/fixture check, not a full RTC release build or live-media test. Perform the full local build and runtime acceptance before publishing.

## Verify and publish

Select the runtime build you intend to publish. This PowerShell example selects the newest by write time; inspect the printed name and confirm it is the intended tested build.

```powershell
$Release = Get-ChildItem ".\dist\mautrix-whatsapp-call-*.zip" |
    Sort-Object LastWriteTime -Descending |
    Select-Object -First 1
if (-not $Release) { throw "Runtime ZIP missing" }
$Checksum = "$($Release.FullName).sha256"
$Expected = ((Get-Content -LiteralPath $Checksum -Raw).Trim() -split "\s+")[0].ToLower()
$Actual = (Get-FileHash -LiteralPath $Release.FullName -Algorithm SHA256).Hash.ToLower()
Write-Host $Release.FullName
if ($Actual -ne $Expected) { throw "Runtime checksum mismatch" }
```

In Linux/WSL, `bash build/verify-package.sh /path/to/runtime.zip` checks the exact allowed file inventory, complete internal manifest, matching binary copies, the mandatory format-2 build record, AMD64 ELF headers, executable modes and ZIP paths. The runtime packager never copies generated state or unknown local files into the archive. The source packager requires a clean committed tree. The build record binds the release binaries and source versions to the source snapshot and all required successful test/build log hashes. Before publication the builder rechecks the original checkout, snapshot, binaries and retained logs; the ZIP includes the record, not the potentially sensitive logs. Keep the private build directory for later comparison. Both checksums and the record are local integrity evidence, not independent attestation or authentication of an untrusted publisher. Older runtime packages without this record require the matching older verifier or a full rebuild. Test that exact verified artifact on a compatible deployment and record the results using the [acceptance checklist](../deployment/mautrix-whatsapp-call/OPERATIONS.md#5-live-acceptance-checklist-for-every-deployment-or-dependency-update).

After committing the reviewed source and refreshing any intentional source checksums, build from that clean commit. Deployment documentation is part of the runtime input digest, so changing it requires a newly verified build. The record's `source_sha256` must match `python3 build/build-record.py digest .` for the intended checkout. Do not reuse a runtime ZIP that predates those changes.

Create the corresponding source ZIP and checksum from the same clean commit using `bash build/package-source.sh` (in WSL on Windows). This produces `dist/mautrix-whatsapp-call-source.zip` and its `.sha256`; rename or choose a versioned output path when retaining several versions locally. The packager verifies the local source and refuses dirty trees. It requires the project's own Git checkout, not an extracted source archive or a parent repository. Extracted source archives can still be verified and built without Git metadata.

Publish both runtime and source assets with their checksums together using the GitHub release UI or GitHub CLI. For example, after committing the intended source revision and authenticating `gh`, use a **new** release tag (substitute the real version and tested source commit):

```powershell
$Tag = "vX.Y.Z"
$Commit = (git rev-parse HEAD).Trim()
$Source = (Resolve-Path ".\dist\mautrix-whatsapp-call-source.zip").Path
$SourceChecksum = "$Source.sha256"
# Push the intended branch before creating the tag/release.
git push origin HEAD
if ($LASTEXITCODE -ne 0) { throw "Push failed" }
gh release create $Tag $Release.FullName $Checksum $Source $SourceChecksum `
    --repo "BERNARDO31P/mautrix-whatsapp-call" `
    --target $Commit `
    --draft `
    --title "mautrix-whatsapp-call $Tag" `
    --notes "Prebuilt Linux AMD64 runtime. Verify the matching checksum and follow the installation guide."
```

Use the commit that actually produced the runtime, and ensure it exists on the remote. Publish the exact corresponding source, including required build and installation scripts and applicable dependency source and licence materials. See [Licensing](../LICENSES.md). Do not publish a binary release if its corresponding source cannot be provided. The sample tag is illustrative; do not recreate or overwrite an existing release. Attach the actual build output, not GitHub's automatic source archive. Release notes should mention the architecture, dependency versions, tested clients, changes, migration requirements and known limitations. Review the draft, verify the four attached assets and the actual tag target, and publish it only after acceptance. Verify the public release page and downloadable assets. The stable entry point is <https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases/latest>.

Changes to documentation outside the build input manifest do not require recompilation. Deployment documentation is packaged and included in the build input digest. Keep published archives and checksums unchanged.
