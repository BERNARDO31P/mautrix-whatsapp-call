# Optional Element Web contact-presence integration

This source overlay targets Element Web v1.12.36. It does not modify Matrix's global presence cache, and unmodified Element Web or Element X will not consume the private bridge API.

From the root of an independently obtained, clean Element Web v1.12.36 source tree:

```sh
git apply --check /path/to/mautrix-whatsapp-call/client-overlays/element-web/v1.12.36-contact-presence.patch
git apply /path/to/mautrix-whatsapp-call/client-overlays/element-web/v1.12.36-contact-presence.patch
```

Build Element Web using its upstream instructions. Add `whatsapp_contact_presence_by_hs_url` to the deployed Element configuration, with an exact trusted HTTPS homeserver base URL mapped to `true`. This opt-in is independent of `enable_presence_by_hs_url`, which controls native Matrix presence only. Also enable the bridge's experimental `network.contact_presence` and the applicable owner opt-in. Route only `/_matrix/provision/v3/whatsapp/contact_presence` (POST and CORS preflight) from the trusted homeserver URL to the existing provisioning listener. Enable Matrix authentication in provisioning; never configure a provisioning shared secret in Element or expose it to the browser.

Opening the contact profile in a joined, account-specific WhatsApp direct chat requests a recipient-specific observation and refreshes it while the profile remains visible. The client checks the upstream bridge metadata for the direct-room type, receiver, block and message-request flags before requesting; these are UI hints only. The selected room identifies the login by its receiver, and the request explicitly binds to that login so a stale client cannot silently switch accounts; the bridge refuses ambiguous/shared portals and incorrect selected ghosts. Refreshes are serialized and occur 15 seconds after the preceding request finishes, respecting the bridge account rate limit. No hidden-tab refresh, global presence cache, durable history or cross-account fallback is used. Closing the profile, hiding the tab, expiry or an unknown/failed result discards the observation. Membership or bridge-state changes in the selected room immediately recheck eligibility and cancel/discard observations when eligibility is lost. The displayed last-seen age advances using a monotonic clock and is discarded whenever a new observation lacks an age. This is bounded foreground polling, not a push stream. The native Element X presence UI is not supplied by this overlay.
