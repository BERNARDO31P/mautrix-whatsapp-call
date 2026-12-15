# Architecture

The existing mautrix-whatsapp bridge manages WhatsApp sessions, portals and messages. The call extension handles WhatsApp signalling and connects to the Go MatrixRTC worker over a Unix socket. The worker joins LiveKit using persistent Matrix ghost identities.

The connector's optional calling adapter attaches to a login's existing
WhatsApp connection. It owns call-only state and event routing rather than
creating a second client login or sharing the database across processes.
The ordinary connector retains small hooks for login initialization,
connection lifecycle, call-event dispatch and portal access. The separate
worker speaks the authenticated local RTC protocol. This is a compile-time
adapter and a separate process, not runtime patching of an upstream binary.
An upstream bridge without the adapter cannot attach directly to the worker.

```mermaid
flowchart LR
    WA[WhatsApp] <-->|Signalling and media| Bridge[mautrix-whatsapp]
    Bridge <-->|Unix socket| Worker[MatrixRTC worker]
    Worker <-->|Media| LK[LiveKit]
    Worker <-->|Signalling| HS[Synapse]
    Client[Matrix client] <-->|Signalling| HS
    Client <-->|Media| LK
    JWT[JWT service] --> LK
```

## Services

| Service | Role |
| --- | --- |
| `mautrix-whatsapp` | Messaging, WhatsApp calling and portal management |
| `mautrix-whatsapp-call-worker` | MatrixRTC signalling and encrypted media |
| `mautrix-whatsapp-call-provisioner` | Persistent ghost identity provisioning |
| `livekit` | Media forwarding (SFU) |
| `lk-jwt-service` | LiveKit access tokens |
| `synapse` | Existing Matrix homeserver |

The bridge and worker share `/run/mautrix-whatsapp-call/worker.sock` (mode `0660`). Of the call-specific services, only the provisioner receives the mautrix-whatsapp appservice registration.

## Contact and private-room metadata

The bridge distinguishes contact and portal resync queue keys, so work for one kind cannot suppress work for the other. A dedicated per-login profile loop enumerates existing eligible DMs, including inactive rooms, checks persisted last-refresh timestamps and submits paced metadata-only work through each portal's event lane. Unchanged topics do not require a Matrix topic write. Custom topics are preserved. WhatsApp picture-change and removal events use the contact avatar path independently of the About scheduler. This does not change the call worker or media transport.

## Call admission and media

A notification may reference a membership event the bridge has not seen yet. When the homeserver serves the exact encrypted sticky event with positive remaining lifetime and the bridge can authenticate it to the same inviting device and keys, a bounded fetch can establish that reference. The worker still checks the current membership and slot before dialling. A historical event or a remaining lifetime does not prove the roster is complete, and this path does not accept unencrypted legacy state.

### Inbound call preparation

Before sending WhatsApp preaccept, the bridge asks the local worker whether
call handling is enabled and its local server, HTTP(S) homeserver and private
passphrase configuration are usable. A stale socket, absent reply or older worker that
does not implement the readiness check leaves the offer unclaimed; this is
not a remote decline. The check does not reserve a room or attest to Matrix
membership, and the worker can still become unavailable before pickup. Provider terminal events can retire the offer while readiness or
preaccept is pending.

### Call control backpressure

The provider call queue reserves a bounded set of slots for hangup and
reject controls without changing arrival order. One failing state observer
does not stop later notifications. If a blocked observer fills its per-call
backlog, the bridge retires that call rather than continuing after losing
ordered media controls. A callback already running cannot be interrupted.

The connected worker reads gateway frames in wire order. If its bounded queue
cannot admit the next frame within two seconds, it retires only that call
instead of indefinitely holding the reader or silently dropping media controls.

### Call teardown

After issuing its local Matrix leave, the worker reconciles its legacy membership
or closes the exact MSC slot it created while native media is retired.
Neither phase waits for the other to finish. An ambiguous MSC cleanup keeps
the durable lease for recovery, and both phases retain the same room/slot
reservation. A signalling result does not confirm native retirement or
remote key removal.

### Direct media

Direct call acceptance is distinct from relay availability and playout. If a live relay needs new receive keys for the answering device, the bridge installs them for the currently selected device before reporting acceptance. Provider media readiness means authenticated audio reached the decoder; it is not proof that a Matrix client played it.

Camera stop invalidates pending direct pictures and retains the audio call. The matching start reopens video only after its control reaches the worker. Video resumes with a fresh independently decodable frame; a rejected encoder output does not invalidate the shared audio and control connection. Group media uses separate roster, participant and source controls.

## Group calls

The default group topology uses one aggregate bridge participant and one admitted Matrix endpoint. Audio is mixed and one WhatsApp video source is selected at a time. Group pickup can use explicit acceptance or an initially selected endpoint in the current WhatsApp provider roster with an installed matching epoch and relay readiness; it does not have to wait for the participant to speak. The existing authenticated-media fallback is retained. Provider pickup is not proof of downstream playout. Group key distribution runs in a bounded per-call worker so a newer roster or hangup can retire it. The local epoch is installed only after submissions to the current selected devices succeed; this is not a remote key-installation acknowledgement. Independent group media is experimental and disabled by default. See [client compatibility](CLIENT-CALL-COMPATIBILITY.md).

### WhatsApp group media keys

The call engine holds a future group key until it has an eligible roster and
verifies the distributor against that snapshot. The media registry commits
the chosen key and new roster together or leaves both unchanged. This local
guard does not prove that the provider selected a unique remote distributor,
or that another participant installed the new key.

### WhatsApp video recovery

The relay can request a new keyframe for an authenticated video source even
when no more RTP arrives. A single per-call worker rate-limits feedback per
SSRC and expires silent retries. It verifies the call owner, relay allocation,
receiver and camera or group role before queueing a packet. Old requests do
not carry over to a new camera, relay or participant epoch.

### Independent participant publication scheduling

The experimental group controller validates roster and epoch controls in IPC
order, then routes each admitted ghost's state and media through a dedicated
ordered publisher task. A slow publication or capture does not block another
publisher or the controller's event polling. Each queue holds at most 24
items, with eight entries reserved for state/control messages; a shared 16 MiB
payload budget also includes in-flight input. Media overload or queue age over
500 ms discards media and marks the next frame for that source discontinuous.
Keyframe requests are rate limited per source. State/control queue exhaustion
fails the independent session closed rather than losing an ordered transition.
Retirement revokes all recipient scopes before stopping the tasks, discards
queued input, lets bounded in-flight SDK operations settle, then awaits track
retirement before leaving the child memberships. Admission and retirement
remain coordinated operations; these limits are not end-to-end latency targets
or evidence of native interoperability. Independent group media remains
experimental and disabled by default.

## Storage

The deployment stores generated credentials in `generated/` and persistent Go ghost identity state in its private state directory. Both must be preserved during upgrades.
