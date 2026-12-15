# mautrix-whatsapp-call

WhatsApp voice and video calling for MatrixRTC, alongside upstream
mautrix-whatsapp messaging. The connector and MatrixRTC worker are two
commands in the same Go module under `bridge/`. The worker owns Matrix
signalling and media, and the connector owns WhatsApp and its existing
bridge database. They communicate over an authenticated local Unix socket.

## Build

Use Linux x86-64 or an existing Ubuntu or Debian WSL2 distribution on Windows.
No separate build distribution is needed.

```powershell
Set-Location (Join-Path $HOME 'Downloads\mautrix-whatsapp-call\source')
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\Build.ps1
```

```sh
cd "$HOME/Downloads/mautrix-whatsapp-call/source"
bash build/build.sh
```

The build publishes under `Downloads/mautrix-whatsapp-call/release` by
default. Linux honours the configured XDG Downloads folder. It reuses the
existing cache, checks the exact committed source, and does not install or
start anything. Opus, a C compiler and FFmpeg are still required for media.
See [build and verification](docs/BUILD.md).

- [New installations and migration](docs/DEPLOY.md)
- [PC uninstall and server cleanup](docs/MAINTENANCE.md)
- [Client and calling compatibility](docs/CLIENT-CALL-COMPATIBILITY.md)
- [Homeserver limitations](docs/MATRIXRTC-UPGRADE-BLOCKERS.md)
- [Licence notices](LICENSES.md)
