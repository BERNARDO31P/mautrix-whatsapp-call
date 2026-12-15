# MatrixRTC upstream limits

## Authoritative group membership after sync loss

Receiving and decrypting the events in a successful sync response does not
prove that the worker has received every relevant roster event. The reviewed
Synapse 1.167.0 sticky event implementations bound batch size and keep
per-room catch-up position server-side. The serializer can also remove
expired and timeline-duplicated events after batching. Neither a short nor
an empty response therefore proves the room is caught up.

The worker binds media to the exact admitted member, device, keys and focus,
and retires authority on lost sync or inconsistent admission. An alternate
room-state roster is not a proof that no other sticky memberships exist.
Do not re-admit an independent group on the strength of a cached snapshot,
a quiet period or two agreeing local observations.

This remains upstream until a room-scoped freshness and delivery boundary
is exposed on the active subscription, and clients can account for pending,
in-flight and lost encrypted events at that same boundary. The group
implementation can observe positive evidence of known participant
withdrawals; it cannot infer an unknown participant's presence or absence.
