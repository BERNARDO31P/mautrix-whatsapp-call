# Go MatrixRTC runtime

This release path builds the bridge and call worker with Go, without Rust or
Cargo. Opus is still a native codec build input, and FFmpeg is used for video.
The build reuses the existing cache and publishes to the project's Downloads
release directory unless a different output directory is specified.

For a fresh calling installation, use `compose.initial-go.yml`. The
optional worker-only overlay does not switch an existing connector.
Prepare private configuration and state directories for the Go worker. Use the exact
worker and connector Unix identities configured for the socket, and preserve
the existing private replay directory and its retention period.

For an existing identity, prepare a separate Go Matrix device with the
original recovery key and an independently approved root. Never reuse the
native access token or device database. For an explicitly reserved new ghost,
the first-time provisioner uses only the configured application-service
namespace for login issuance, then provisions through the resulting device
token. It stores the retry barrier and its recovery material privately, checks
published keys and the backup version against the same root, and leaves calls
disabled. An unclear server response or a request for further authentication
does not authorize a repeated login or an identity reset. New Go identities can
queue encrypted backups of their own still-authorized Megolm signalling
sessions. The queue does not export RTC media keys or historical sessions.
Existing native backups are left intact.

The release root ships `install-or-upgrade.sh` and `server-cleanup.sh`.
The latter previews old downloads by default and never uninstalls services. With the exact project name,
directory, and all existing Compose files, use `--inspect` first. For a
supported native installation, `--prepare` can discover legacy routes for
the full ready identity inventory or use independently reviewed private
plans. If the live stock connector was started from a separate base file,
the installer preserves that connector definition without applying the old
calling overlay to it. The installer refuses to guess if it cannot verify
the original definition against the live deployment. Use `--apply` only
for the reviewed, backed-up maintenance window; `--rollback` uses the
recorded switch. Never use the fresh overlay to replace an installation
with existing state.

A cutover overlay keeps the existing connector image and socket destination,
points only that mount at the Go worker, and leaves the native worker and
provisioner available for rollback. Build and verify the Go image before the
maintenance window. A switch requires an explicit maintenance confirmation,
the exact approved Compose model and a writable shared replay ledger. It
stops the old connector before switching workers, and verifies the new socket
and the worker's readiness before recording success. The rollback reuses the
unchanged native configuration and checks the result. Building and verifying a release does not start or switch an installed stack.

The current offline checks cover source, build, synthetic Matrix onboarding,
local wire behavior, and Compose rendering. They do not prove end-to-end
calling or authoritative Synapse roster recovery after an interrupted sync.

First-time provisioning assumes the application-service ghost has already
been registered by the connector. It requires the homeserver to issue a
separate device token. For example, Synapse's MSC4190-only application-service
configuration rejects its legacy dedicated login. Such an installation must
keep its supported existing backend until scoped device credentials are
available; this worker does not use the broad application-service token as a
runtime substitute.
