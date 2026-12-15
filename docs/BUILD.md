# Build and verification

The production Go module is `bridge/`. The bridge is
`cmd/mautrix-whatsapp` and the RTC worker is `cmd/matrixrtc-go-worker`.
The upstream module checksum and the reviewed local patches are used to verify the
checked-in LiveKit Go SDK against its pinned module archive.

Run `bash build/build.sh` on Linux or `Build.ps1` in Windows with an
existing WSL2 distribution. Both build the exact committed source and
publish to the project's Downloads release directory by default. The
release build uses the pinned Go toolchain and Linux build tools; it does
not require Python. Separate deployment utilities are unchanged.
For a different location pass a release-directory argument on Linux or
`-OutputRoot` on Windows. On Debian or Ubuntu, opt in to installing missing
build packages with `MAUTRIX_WHATSAPP_GO_INSTALL_DEPS=1` or Windows
`-InstallBuildDependencies`.

The release runs fresh Go race tests against the pinned media tools,
rechecks Go modules and builds two static Linux x86-64 commands. It runs
the compiled worker's local wire and TLS self-tests and the bridge's
version check. The ZIP includes source revision and required evidence
digests; the verifier checks its exact file scope and manifests. Use
`bash build/verify-package.sh RELEASE.zip` for that verification. The
`build/verify-source.sh` command exercises the source-layout and package
regressions without installing or starting a service.
