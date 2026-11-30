# mautrix-whatsapp-call

WhatsApp voice and video calling for Matrix, based on [mautrix-whatsapp](https://github.com/mautrix/whatsapp), MatrixRTC and LiveKit.

The project extends an existing mautrix-whatsapp installation. Messages continue to use the original WhatsApp bridge.

> Calling is experimental. Source and offline tests do not establish live interoperability. Run the full pinned-toolchain build and the [live acceptance checklist](deployment/mautrix-whatsapp-call/OPERATIONS.md#5-live-acceptance-checklist-for-every-deployment-or-dependency-update) before using a new release in production.

## Features

- Incoming and outgoing audio/video calls
- Call acceptance, rejection and termination
- Microphone and camera controls
- WhatsApp call availability and business account detection
- Group call support with an aggregate bridge participant
- Repair of stale phone-number-to-LID direct-chat mappings during upgrades
- Optional WhatsApp About text and known phone number in private room descriptions, refreshed automatically
- Event-driven profile picture updates and an uninstall path that retains native MatrixRTC
- Optional privacy-aware Matrix owner presence and temporary online state from bridged Matrix activity
- Optional, recipient-scoped WhatsApp contact presence and last-seen display in a compatible Element Web build

See [client compatibility](docs/CLIENT-CALL-COMPATIBILITY.md) for limitations and experimental client extensions.

## Requirements

- Linux AMD64 (x86_64)
- Docker and Docker Compose
- An existing Synapse and mautrix-whatsapp installation
- A MatrixRTC-capable client, such as Element X
- HTTPS reverse proxy and reachable LiveKit media ports

The installer configures LiveKit and the Element JWT service. See the [installation guide](deployment/mautrix-whatsapp-call/INSTALLATION.md) for the supported topology and ports.

## Installation

Download the Linux runtime ZIP and its matching checksum from [Releases](https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases). Follow the [installation guide](deployment/mautrix-whatsapp-call/INSTALLATION.md) to verify and extract the archive, then run the guided installer.

For upgrades, preserve the existing configuration, credentials and worker state. See [Operations](deployment/mautrix-whatsapp-call/OPERATIONS.md).

To enable private-chat descriptions, set `network.dm_profile_topic: true` in the bridge configuration. The room topic is not end-to-end encrypted; the option is off by default. Use `!wa sync dm-profiles` once for a manual refresh, or let the daily scheduler refresh eligible rooms. See [configuration](deployment/mautrix-whatsapp-call/INSTALLATION.md#configuration).

Owner presence and the activity fallback require an explicit owner opt-in. Contact presence is separately opt-in and uses an [optional Element Web source overlay](client-overlays/element-web/README.md); stock Element X is unchanged. See the [presence configuration](deployment/mautrix-whatsapp-call/INSTALLATION.md#optional-presence-and-activity-mirroring).

To return to the stock WhatsApp bridge without removing native MatrixRTC, preview `bash mautrix-whatsapp-call/uninstall.sh --plan` from the Matrix root. See [uninstall instructions](deployment/mautrix-whatsapp-call/OPERATIONS.md#uninstall-the-calling-extension-retain-native-matrixrtc) before applying.

## Build from source

### Windows (WSL2)

Download and extract the source archive from [Releases](https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases), or clone the repository. Open the extracted source directory and run `Run.cmd`. The build assistant guides you through WSL2 setup, storage and compilation. If Windows needs a restart, run it again afterwards.

### Linux

On Debian or Ubuntu, download and extract the source archive, or clone the repository. From its root directory, run:

```bash
bash build-guided.sh
```

Both assistants download the pinned build dependencies, run the tests and produce a Linux AMD64 runtime ZIP and checksum. Experienced users and automated builds can use the [command-line build options](docs/BUILD.md).

## Documentation

- [Architecture](docs/ARCHITECTURE.md)
- [Client compatibility and extensions](docs/CLIENT-CALL-COMPATIBILITY.md)
- [Build instructions](docs/BUILD.md)
- [Installation](deployment/mautrix-whatsapp-call/INSTALLATION.md)
- [Operations](deployment/mautrix-whatsapp-call/OPERATIONS.md)
- [Migration](docs/MIGRATION.md)
- [Updating dependencies](docs/UPDATING.md)
- [Testing](docs/TESTING.md)
- [Publishing releases](docs/RELEASING.md)
- [Upstream sources and dependencies](docs/PROVENANCE.md)

## Security

See [SECURITY.md](SECURITY.md).

## Licence

Free and open-source under [AGPLv3](LICENSE). Personal and commercial use, modification and redistribution are permitted under the applicable licence terms. See [LICENSES.md](LICENSES.md) for upstream licences and redistribution requirements.
