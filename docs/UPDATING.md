# Updating mautrix-whatsapp-call and its dependencies

`mautrix-whatsapp-call` pins its source, toolchain and runtime dependencies. A normal Docker image pull is **not** the mechanism used to update the modified bridge or the call worker.

## 1. Normal project release update

For normal users, the recommended dependency-update path is to update this repository to a newer tested release rather than manually changing individual pins.

Download the prebuilt runtime and its matching `.zip.sha256` file from [Releases](https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases). If you prefer to build from source, check out the desired release tag and follow [BUILD.md](BUILD.md).

Follow the [installation guide](../deployment/mautrix-whatsapp-call/INSTALLATION.md) to verify the archive, back up the existing deployment and run the guided installer. Preserve these directories across every upgrade:

```text
/opt/matrix/mautrix-whatsapp-call/generated/
/opt/matrix/mautrix-whatsapp-call/worker-state/
```

The installer temporarily disables calls while changing runtime wiring and restores the previous `MATRIXRTC_ENABLE_CALLS` value only after verification succeeds. Follow the [operations guide](../deployment/mautrix-whatsapp-call/OPERATIONS.md) for rollback and live acceptance checks.

## 2. Updating the rest of the Docker Compose stack

The call-enabled `mautrix-whatsapp` service is defined by merging the existing Matrix stack with this overlay:

```text
docker-compose.yml
mautrix-whatsapp-call/compose.yml
```

The overlay changes `mautrix-whatsapp` to use the locally built image:

```text
mautrix-whatsapp-call-bridge:local
```

It also adds the worker socket mount and the call worker/provisioner services.

### Safe container pull

To update an individual compatible registry-backed service, specify its actual Compose service name. This example uses `postgres`; plan downtime and verify compatibility before running it:

```bash
cd /opt/matrix

docker compose \
    -f docker-compose.yml \
    -f mautrix-whatsapp-call/compose.yml \
    pull postgres

docker compose \
    -f docker-compose.yml \
    -f mautrix-whatsapp-call/compose.yml \
    up -d --no-deps --pull never postgres
```

Do not pull or recreate all services indiscriminately. The bridge, worker and provisioner are local build services. The pinned JWT image must retain the identity checked by the installer; `--ignore-buildable` does not exclude this registry-backed service. Update the JWT service only as part of a reviewed project release and its installer.

### Do not recreate the stack using only the base Compose file

If you run commands such as:

```bash
docker compose -f docker-compose.yml pull
docker compose -f docker-compose.yml up -d
```

without the `mautrix-whatsapp-call/compose.yml` overlay, Docker Compose sees only the original `mautrix-whatsapp` service definition. If that base service points at the normal upstream mautrix-whatsapp image, Compose may pull and recreate that ordinary image. Message bridging should still work, but the calling extension, private worker socket and call-worker integration are no longer attached to that bridge container.

This does not destroy the persistent call state. Reapplying the overlay and running the installer restores the call-enabled bridge, but avoiding the accidental downgrade is preferable.

### Optional: make the overlay automatic

On a Linux server using the supported `/opt/matrix` layout, you may put this in `/opt/matrix/.env`:

```dotenv
COMPOSE_FILE=docker-compose.yml:mautrix-whatsapp-call/compose.yml
```

After that, commands run from `/opt/matrix` can use simply:

```bash
docker compose config
docker compose pull postgres
docker compose up -d --no-deps --pull never postgres
```

Do not overwrite an existing custom `COMPOSE_FILE`; merge the project overlay into it instead. Explicit `-f` arguments remain the least ambiguous option.

If the extension has been uninstalled, use the generated `compose.native.yml` overlay rather than the old calling overlay, and update any optional `COMPOSE_FILE` assignment accordingly. See [Operations](../deployment/mautrix-whatsapp-call/OPERATIONS.md#uninstall-the-calling-extension-retain-native-matrixrtc).

## 3. Updating pinned upstream dependencies as a maintainer

Dependency bumps are source changes and must go through the full build/test/release process. Do not update only a version string.

The central pin file is:

```text
build/versions.env
```

### mautrix-whatsapp

The modified bridge source is vendored under `bridge/`.

When moving to a newer mautrix-whatsapp release:

1. merge/rebase the new upstream source into `bridge/` while preserving the call integration;
2. update `MAUTRIX_VERSION` and `MAUTRIX_BASE_COMMIT` in `build/versions.env`;
3. update the default base-image tag in `deployment/mautrix-whatsapp-call/bridge/Dockerfile` and `deployment/mautrix-whatsapp-call/compose.yml`;
4. refresh local source checksums with `python3 build/source-hashes.py --update`;
5. run the full Go, worker and integration test suite and build a runtime package.

Changing only `MATRIXRTC_BRIDGE_BASE_IMAGE` updates the container base but does **not** update the checked-in modified bridge source. Those versions must stay compatible.

### meowcaller

The effective meowcaller source is vendored at:

```text
bridge/third_party/meowcaller/
```

For an update:

1. merge the new upstream meowcaller source into that directory;
2. update `MEOWCALLER_BASE_COMMIT`;
3. update Go module sums/dependencies if upstream changed them;
4. refresh local source checksums with `python3 build/source-hashes.py --update`;
5. run all meowcaller and bridge tests.

### Whatsmeow dependency overlay

The bridge and standalone Meowcaller must select the same reviewed Whatsmeow
revision. `build/dependency-overlays/whatsmeow-presence.json` pins the version,
module and module-file checksums, patch checksum and exact pre/postimage of the
presence parser. The offline source check rejects mismatched direct pins and
checksums before native dependency preparation. The build also resolves and
verifies both original Go module graphs before preparing a private overlay.

When updating Whatsmeow, review the upstream parser first. If upstream has
fixed the unknown-presence handling, remove the overlay and its build hooks
as a deliberate source change. Otherwise port and review the minimal patch,
update both module graphs and checksums, regenerate the manifest from verified
upstream source, and verify the exact patched file. Do not simply change the
manifest version to bypass a mismatch. Never edit the shared Go module cache.

### matrix-rust-rtc / Matrix Rust SDK

MatrixRTC source is vendored under `rtc/`. The Matrix Rust SDK revision and Rust dependencies are resolved through Cargo.

For an update:

1. merge the desired matrix-rust-rtc upstream revision into `rtc/`;
2. update `MATRIX_RUST_RTC_BASE_COMMIT`;
3. update `MATRIX_RUST_SDK_REV` and the Cargo manifests when the SDK pin changes;
4. regenerate/update `rtc/Cargo.lock` deliberately and keep `--locked` builds passing;
5. refresh local source checksums with `python3 build/source-hashes.py --update`;
6. run MatrixRTC core tests, default worker tests and the RTC-enabled worker tests.

### Go, Rust, LLVM/Clang and LiveKit WebRTC build inputs

These large build inputs are downloaded into `~/.cache/mautrix-whatsapp-call/`, not committed to Git.

Their versions, URLs and integrity values live in `build/versions.env` and are consumed by `bootstrap/prepare-build-inputs.sh`.

When bumping one of them, update all corresponding version/URL/SHA-256 values and recompute the relevant prepared-input digest (`*_INPUT_TREE_SHA256`). The bootstrap will discard/recreate an incompatible cached input automatically.

The important pins include:

- `GO_VERSION` / `GO_SHA256`;
- `RUST_VERSION` plus the Rust component URLs and SHA-256 values;
- `LLVM_VERSION` / `LLVM_SHA256` / `LLVM_SIZE`;
- `WEBRTC_RELEASE_TAG` / `WEBRTC_SHA256`;
- `WEBRTC_SYS_VERSION` and `LIBWEBRTC_CRATE_VERSION` when the Rust WebRTC crates change.

### LiveKit server and Element JWT service

Their runtime image versions are pinned directly in:

```text
deployment/mautrix-whatsapp-call/compose.yml
```

For a reviewed JWT version change, update the installer image contract and verify client dialects and room aliases alongside the Compose pin. Test the migration in staging before deployment. Update the image tags there, then run the full runtime verification. A plain `docker compose pull` does not advance a pinned tag to a new release; it only fetches the image currently named by that tag.

## 4. Testing dependency updates

At minimum run the source/project checks:

```bash
bash build/verify-source.sh
python3 -B tests/test_project.py
for test in tests/shell/*.sh; do bash "$test"; done
```

Then run a normal full build. The build additionally exercises focused Go tests, meowcaller tests, MatrixRTC core tests, default worker tests and RTC-enabled worker tests before producing the runtime ZIP.

After deploying, run:

```bash
cd /opt/matrix
bash mautrix-whatsapp-call/verify-worker.sh
```

Finally perform live outgoing/incoming audio/video acceptance tests before publishing the dependency bump as a release.

For the complete server-side download, checksum, backup, rollback, credential-preservation and troubleshooting workflow, see the [operations guide](../deployment/mautrix-whatsapp-call/OPERATIONS.md) and [installation guide](../deployment/mautrix-whatsapp-call/INSTALLATION.md).

### Staging rehearsal: container update then extension update

Use a separate restore-tested staging deployment with its own Compose project,
ports, database, accounts and credentials. Do not connect a clone of a live
WhatsApp session while the production bridge is connected. Preserve the current
verified runtime, configuration and database backups before each stage.

1. Install the current extension using its verified runtime and the guided
   installer. Verify message delivery, worker health and the call checklist.
2. Review candidate Docker image tags and change only the intended staging
   service pins. Pull the selected compatible registry services using the
   combined Compose files, then recreate those services. Keep the local bridge,
   worker and provisioner and their state. Verify the updated stack.
3. Run the existing extension installer again. A compatible dependency update
   may succeed. The installer is not a dynamic patch against the registry
   bridge: its own compiled binary replaces the upstream executable. A JWT
   image-contract mismatch is a deliberate refusal, not a reason to bypass the
   preflight. An incompatible upstream bridge database schema must not be
   opened by the old extension. Check the schema and release notes before
   attempting this; rehearse a refusal on staging, never induce one in production.
4. For a new upstream bridge version, integrate its source and review the
   extension hooks and dependency pins as described above. Build and verify a
   new clean source revision, then install the new verified runtime using the
   same installer. Re-run message, call and presence acceptance. If any check
   fails, stop and follow the coordinated rollback procedure, not a blind retry.

A successful container pull does not change the vendored bridge source or prove
compatibility with a newer official bridge. This rehearsal is a procedure, not
evidence that a real container migration has already been tested.
