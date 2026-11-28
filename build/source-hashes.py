#!/usr/bin/env python3
"""Refresh local source-tree checksums after reviewing source changes."""
import argparse
import hashlib
import os
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
TREES = {
    "BRIDGE_SOURCE_TREE_SHA256": "bridge",
    "MEOWCALLER_SOURCE_TREE_SHA256": "bridge/third_party/meowcaller",
    "RTC_SOURCE_TREE_SHA256": "rtc",
}


def tree_hash(root, file_digests=None):
    if file_digests is None:
        file_digests = {}
    if not root.is_dir() or root.is_symlink():
        raise ValueError(f"Invalid source directory: {root}")
    digest = hashlib.sha256()
    # A depth-first traversal sorted by each entry name has the same order
    # as sorting all relative path tuples, without materialising that list.
    def visit(directory, prefix):
        with os.scandir(directory) as scan:
            entries = sorted(scan, key=lambda entry: entry.name)
        for entry in entries:
            if entry.name == ".git":
                continue
            relative = prefix + entry.name
            if entry.is_symlink():
                raise ValueError(f"Unexpected source symlink: {entry.path}")
            if entry.is_dir(follow_symlinks=False):
                visit(entry.path, relative + "/")
            elif entry.is_file(follow_symlinks=False):
                path = Path(entry.path)
                if path not in file_digests:
                    file_digests[path] = hashlib.sha256(path.read_bytes()).digest()
                digest.update(relative.encode() + b"\0" + file_digests[path] + b"\n")
            else:
                raise ValueError(f"Unexpected source path: {entry.path}")

    visit(root, "")
    return digest.hexdigest()


def refresh(root, apply=False):
    versions = root / "build/versions.env"
    if versions.is_symlink():
        raise ValueError("versions.env must not be a symlink")
    original = versions.read_bytes()
    updated = original
    changes = []
    # Meowcaller is nested inside bridge: reuse only file digests computed
    # during this invocation, never cached results from an earlier check.
    file_digests = {}
    for name, directory in TREES.items():
        pattern = rb"(?m)^" + name.encode() + rb"=([0-9a-f]{64})(?=\r?$)"
        matches = list(re.finditer(pattern, original))
        if len(matches) != 1:
            raise ValueError(f"Expected exactly one {name} assignment")
        value = tree_hash(root / directory, file_digests)
        if value.encode() != matches[0][1]:
            changes.append(name)
            updated = re.sub(pattern, name.encode() + b"=" + value.encode(), updated)
    if apply and changes:
        if versions.read_bytes() != original:
            raise ValueError("versions.env changed during checksum calculation")
        versions.write_bytes(updated)
    return changes


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="Report source hashes that need updating")
    mode.add_argument("--update", action="store_true", help="Update only the three local source-tree hashes")
    args = parser.parse_args()
    try:
        changes = refresh(ROOT, args.update)
    except (OSError, ValueError) as exc:
        parser.exit(2, f"Source checksum error: {exc}\n")
    for name in changes:
        print(f"{name}: {'updated' if args.update else 'changed'}")
    if not changes:
        print("Local source checksums are current.")
    elif args.check:
        parser.exit(1, "Review your source changes, then run with --update if intentional.\n")
