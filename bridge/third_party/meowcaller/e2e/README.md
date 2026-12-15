# Upstream E2E reference (not part of the bridge build)

These upstream Meowcaller fixtures use Hypermeow and its fork-specific `SocketConfig` API to connect to the Barback test server. The bridge intentionally uses the official Whatsmeow module, which does not implement that API. They are retained for reference, not counted as passing bridge tests. Porting the harness requires a separate test-only provider abstraction; do not alter production trust or connection settings to run these fixtures.
