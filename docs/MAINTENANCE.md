# Maintenance

## Remove generated files from a Windows PC

From the source checkout:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\Uninstall-PC.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\Uninstall-PC.ps1 -Apply
```

The first command previews; the second removes the named generated downloads.
It preserves the source checkout, extracted directories, installed WSL
distributions, and their virtual disks. For a nonstandard Downloads folder
pass `-DownloadsDirectory` with an actual local directory.

For disposable build scratch inside WSL, add `-DistroName` with the exact
registered name shown by `wsl.exe --list --verbose`. By default it checks the
distro's usual Linux account; add `-WslRoot` only for builds you ran as root.
It refuses a held build lock and preserves the Go toolchain, dependency
archives, compiled Go cache, and build records. This is not a server command.

## Clean old downloads from the server without uninstalling

From the unpacked Linux release on the Docker host:

```bash
bash ./server-cleanup.sh --include-extracted --include-diagnostics
bash ./server-cleanup.sh --include-extracted --include-diagnostics --apply
```

The default Downloads path is `~/Downloads/mautrix-whatsapp-call/release`
(or the configured XDG Downloads folder). Override it with
`--release-directory` and set `--project-directory` if your Compose project
is not `/opt/matrix`. Set `--keep` to control the number of newest releases
retained in addition to deployment references. Cleanup checks mounted
paths and recorded Go cutover references, including stopped containers.
An altered extraction is retained, together with its ZIP. The script
does not stop Docker services, unregister anything, remove service data,
or prune Docker images and volumes. Run it between upgrades, not during one.

The v0.1.7 native uninstaller is not a Go uninstaller. It rewrites the
native configuration and targets native services. Do not run it on an
active Go upgrade. Cleanup does not restore stock mautrix-whatsapp. See
[the recorded rollback procedure](DEPLOY.md#switch-and-rollback) for a
supported reversal of a recorded native-to-Go cutover.
