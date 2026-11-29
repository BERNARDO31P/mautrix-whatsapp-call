# Migration from an existing deployment

This migration preserves the existing Matrix/Synapse installation, WhatsApp bridge database/configuration, MatrixRTC registrations/secrets, room state and worker state. Only project-owned deployment paths, Compose service/image names and the private worker socket path change.

## Windows

Download the prebuilt runtime from [Releases](https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases), or extract the source and double-click `Run.cmd` to build it on Windows. See [BUILD.md](BUILD.md) for other build options.

The build output is `dist/mautrix-whatsapp-call-<timestamp>.zip` plus a sibling `.sha256` file.

## Server cutover

Back up the deployment, including databases, credentials and worker state. Upload the new runtime ZIP and checksum to the server, verify both the outer ZIP and its internal `SHA256SUMS`, then stop/remove only the old call worker and provisioner. Do not delete the Matrix stack or the mautrix-whatsapp database/configuration.

The installer uses `/opt/matrix/mautrix-whatsapp-call/`. Preserve `generated/` and `worker-state/` from the previous deployment directory and move them unchanged into the new project directory. Older MatrixRTC deployments commonly stored those directories under `/opt/matrix/matrixrtc/`.

Copy the new deployment tree into `/opt/matrix/mautrix-whatsapp-call/`, validate the merged Compose configuration, then run:

```bash
cd /opt/matrix
bash mautrix-whatsapp-call/install-or-upgrade.sh
bash mautrix-whatsapp-call/verify-worker.sh
```

After successful verification, the previous project deployment directory, its old worker/provisioner containers and socket volume, and any unused old images may be removed.

## Existing direct chats and PN-to-LID migration

The installer repairs functional-member state and unambiguous `m.direct` mappings for confirmed WhatsApp DMs. It removes stale phone-number ghost associations only when the room membership confirms that the old PN ghost left and the canonical LID ghost is joined, subject to namespace and participant checks. Existing rooms, room versions, actual WhatsApp contacts and unrelated mappings are retained. A private account-data backup is written before removing stale associations. This is an installer/manual repair, not a guarantee that future upstream identity migrations are normalized immediately at runtime.

For a standalone repair, close Matrix clients temporarily and run:

```bash
cd /opt/matrix
bash mautrix-whatsapp-call/migrate-rooms.sh --direct-chats-only
```

Review the `direct_stale_removed` counter and any unresolved/failed counters. Reopening the client (or clearing its cache if necessary) should refresh classification. See [Operations](../deployment/mautrix-whatsapp-call/OPERATIONS.md) for details.

## Permissions

Runtime packaging and installation normalize project code to non-writable Linux modes even when the source checkout comes from Windows/DrvFS. `generated/` and `worker-state/` remain private (`0700` directories, `0600` regular files).

## Compatibility

`MATRIXRTC_*` environment variables, MatrixRTC appservice registration filenames/IDs and upstream MatrixRTC crate/protocol names remain unchanged for compatibility with existing deployments.

The room migration intentionally enables missing call-event permissions in legacy encrypted WhatsApp portals with standard Matrix defaults (`state_default: 50`, `events_default: 0`). Custom inherited defaults for the relevant event class, existing explicit permissions and bridge-managed restrictions are retained. Restriction markers distinguish inherited rules from explicitly configured rules so the bridge can restore the correct origin. Existing explicit restrictions are not automatically relaxed by migration. A standard default deliberately chosen by an administrator is indistinguishable from an ordinary default; review eligible rooms before migration if that distinction matters.
