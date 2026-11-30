#!/usr/bin/env python3
"""Prepare a conservative, stock-compatible WhatsApp configuration."""
import sys
from pathlib import Path

from config_files import load, dump, atomic_write, protected_mode


def stock_config(cfg):
    network = cfg.get("network")
    if not isinstance(network, dict):
        raise ValueError("network mapping required")
    # The experimental WhatsApp VoIP switch and call notices exist upstream;
    # return them to the upstream non-call defaults. Preserve messaging flags.
    network["experimental_whatsapp_voip"] = False
    network["call_start_notices"] = True
    for key in ("rtc_gateway_socket", "dm_profile_topic", "matrix_presence_user", "matrix_presence_users", "matrix_activity_seconds", "contact_presence"):
        network.pop(key, None)
    return cfg


def native_overlay(cfg):
    services = cfg["services"]
    return {"services": {name: services[name] for name in ("livekit", "lk-jwt-service")}}


def main():
    args = sys.argv[1:]
    mode = args.pop(0) if args and args[0].startswith("--") else "--stock-config"
    if len(args) != 2:
        raise SystemExit("Expected source and destination")
    source, target = map(Path, args)
    if not source.is_file() or source.is_symlink() or target.is_symlink():
        raise SystemExit("Expected regular configuration files")
    content = source.read_bytes()
    cfg = load(content.decode())
    if mode == "--stock-config":
        content = dump(stock_config(cfg)).encode()
    elif mode == "--native-overlay":
        content = dump(native_overlay(cfg)).encode()
    elif mode not in ("--replace", "--publish-native"):
        raise SystemExit("Unknown mode")
    if mode == "--publish-native" and target.exists() and target.read_bytes() != content:
        raise SystemExit("Existing native overlay differs; review before replacing")
    st = target.stat() if target.exists() else source.stat()
    atomic_write(target, content, st, protected_mode(st.st_mode))


if __name__ == "__main__":
    main()
