# Docker Compose deployment

See [Installation](INSTALLATION.md) for initial setup and [Operations](OPERATIONS.md) for maintenance and recovery.

The runtime is installed under `/opt/matrix/mautrix-whatsapp-call/` alongside the existing Synapse and mautrix-whatsapp Compose project.

```bash
cd /opt/matrix
bash mautrix-whatsapp-call/install-or-upgrade.sh --initialize
```

For upgrades, omit `--initialize` to retain the existing settings. Preserve `generated/` (credentials and registrations) and `worker-state/` (persistent MatrixRTC identities and encrypted stores). Neither directory belongs in source control.

Optional private-room profile descriptions are documented in [Installation](INSTALLATION.md#configuration). The [uninstall procedure](OPERATIONS.md#uninstall-the-calling-extension-retain-native-matrixrtc) restores the stock bridge while retaining native MatrixRTC and persistent state.
