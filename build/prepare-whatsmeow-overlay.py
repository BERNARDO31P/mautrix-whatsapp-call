#!/usr/bin/env python3
"""Prepare a private, pinned Whatsmeow source overlay without mutating Go cache.

The input must be a module directory already verified by the caller (go mod
verify). This helper is deliberately independent of a particular builder.
"""
import argparse
import base64
import hashlib
import json
import re
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent / "dependency-overlays"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reviewed_manifest():
    manifest = json.loads((ROOT / "whatsmeow-presence.json").read_text())
    if sha(ROOT / "whatsmeow-presence.patch") != manifest["patch_sha256"]:
        raise ValueError("Unreviewed Whatsmeow patch checksum")
    return manifest


def verify_project(root):
    """Offline direct-pin preflight; Go still verifies resolved module graphs."""
    manifest = reviewed_manifest()
    module, version = manifest["module"], manifest["version"]
    expected = {version: manifest["module_sum"], version + "/go.mod": manifest["go_mod_sum"]}
    for value in expected.values():
        if not value.startswith("h1:") or len(base64.b64decode(value[3:], validate=True)) != 32:
            raise ValueError("Invalid reviewed Whatsmeow module checksum")
    for directory in (root / "bridge", root / "bridge/third_party/meowcaller"):
        # The checked-in files use canonical gofmt module syntax. This is an
        # early direct pin check, not a replacement for Go's graph resolution.
        requirements = re.findall(r"(?m)^\s*(?:require[ \t]+)?" + re.escape(module) + r"[ \t]+([^ \t\r\n]+)[ \t]*(?://[^\n]*)?$", (directory / "go.mod").read_text())
        if requirements != [version]:
            raise ValueError(f"Unreviewed Whatsmeow direct pin in {directory / 'go.mod'}")
        for revision, checksum in expected.items():
            entries = [line.split() for line in (directory / "go.sum").read_text().splitlines()]
            matches = [entry[2:] for entry in entries if entry[:2] == [module, revision]]
            if matches != [[checksum]]:
                raise ValueError(f"Unreviewed Whatsmeow module checksum in {directory / 'go.sum'}: {revision}")


def prepare(source, destination, version):
    manifest = reviewed_manifest()
    patch = ROOT / "whatsmeow-presence.patch"
    if version != manifest["version"]:
        raise ValueError("Unreviewed Whatsmeow version")
    source = source.resolve(strict=True)
    destination = destination.absolute()
    if destination.exists() or destination.is_symlink():
        raise ValueError("Overlay destination already exists")
    if source in destination.resolve().parents:
        raise ValueError("Overlay destination must not be inside the source")
    if any(path.is_symlink() for path in source.rglob("*")):
        raise ValueError("Unexpected symlink in dependency")
    if (source / "go.mod").read_text().splitlines()[0] != "module " + manifest["module"]:
        raise ValueError("Unexpected Go module")
    target = manifest["file"]
    if sha(source / target) != manifest["preimage_sha256"]:
        raise ValueError("Whatsmeow source differs from reviewed preimage")
    if not destination.parent.is_dir():
        raise ValueError("Overlay parent must already exist")
    with tempfile.TemporaryDirectory(prefix="whatsmeow-overlay-", dir=destination.parent) as scratch:
        staging = Path(scratch) / "module"
        shutil.copytree(source, staging, ignore=shutil.ignore_patterns(".git"))
        # Go cache directories are commonly read-only. Change only the copy.
        for entry in (staging, *staging.rglob("*")):
            if entry.is_symlink():
                raise ValueError("Unexpected symlink in dependency")
            entry.chmod(entry.stat().st_mode | 0o200)
        if sha(staging / target) != manifest["preimage_sha256"]:
            raise ValueError("Source changed while copying")
        for args in (["--check"], []):
            subprocess.run(["git", "apply", "--no-index", *args, str(patch)], cwd=staging, check=True)
        if sha(staging / target) != manifest["postimage_sha256"]:
            raise ValueError("Patch did not produce the reviewed file")
        subprocess.run(["git", "apply", "--no-index", "--reverse", "--check", str(patch)], cwd=staging, check=True)
        if destination.exists() or destination.is_symlink():
            raise ValueError("Overlay destination appeared during preparation")
        staging.rename(destination)
    print(manifest["postimage_sha256"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, nargs="?")
    parser.add_argument("destination", type=Path, nargs="?")
    parser.add_argument("version", nargs="?")
    parser.add_argument("--verify-project", type=Path)
    args = parser.parse_args()
    try:
        if args.verify_project is not None:
            if any(value is not None for value in (args.source, args.destination, args.version)):
                parser.error("--verify-project cannot be combined with overlay preparation")
            verify_project(args.verify_project)
        else:
            if any(value is None for value in (args.source, args.destination, args.version)):
                parser.error("source, destination and version are required")
            prepare(args.source, args.destination, args.version)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as exc:
        parser.exit(2, f"Whatsmeow overlay failed: {exc}\n")
