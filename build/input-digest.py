#!/usr/bin/env python3
"""Digest names, contents and symlink targets of pinned Linux build inputs."""
import hashlib
import os
from pathlib import Path
import sys

def selected(kind, name):
    if kind != "rust":
        return True
    return (name in ("bin/rustc", "bin/cargo", "bin/rustdoc")
            or name.startswith(("lib/lib", "lib/rustlib/x86_64-unknown-linux-gnu/lib/",
                                "lib/rustlib/x86_64-unknown-linux-gnu/bin/")))

def digest_file(stream):
    result = hashlib.sha256()
    while chunk := stream.read(1024 * 1024):
        result.update(chunk)
    return result.digest()

def file_identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, info.st_nlink)


def tree(kind, root):
    records = {}
    # Some toolchain archives contain multiple hardlinks to large binaries.
    # Reuse content digests only within this scan, never across builds.
    hardlinks = {}
    pending = [(root, "")]
    while pending:
        directory, prefix = pending.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                rel = prefix + entry.name
                # Match os.walk: descend real directories, never directory
                # symlinks, even when the directory itself is not selected.
                if entry.is_dir(follow_symlinks=False):
                    pending.append((entry.path, rel + "/"))
                    continue
                if not selected(kind, rel):
                    continue
                if entry.is_symlink():
                    records[rel] = b"L" + os.fsencode(os.readlink(entry.path))
                elif entry.is_file(follow_symlinks=False):
                    with open(entry.path, "rb") as stream:
                        info = os.fstat(stream.fileno())
                        identity = file_identity(info) if info.st_nlink > 1 else None
                        if identity is not None and identity in hardlinks:
                            content = hardlinks[identity]
                        else:
                            content = digest_file(stream)
                        if identity is not None:
                            if file_identity(os.fstat(stream.fileno())) != identity:
                                raise ValueError(f"Toolchain file changed during digest: {rel}")
                            hardlinks[identity] = content
                        records[rel] = b"F" + content
    return records

def digest(records):
    result = hashlib.sha256()
    if not records:
        raise ValueError("empty toolchain")
    for path, value in sorted(records.items()):
        result.update(os.fsencode(path) + b"\0" + value + b"\0")
    return result.hexdigest()

if __name__ == "__main__":
    print(digest(tree(sys.argv[1], Path(sys.argv[2]))))
