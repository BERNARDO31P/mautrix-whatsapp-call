#!/usr/bin/env bash
# Offline fixture using the independently pinned Go tree and archive.
set -Eeuo pipefail
[[ $# == 3 ]] || { echo 'Usage: test_prepare_go_toolchain.sh verified-source verified-go-root verified-go-archive' >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
base=$(cd "$1" && pwd -P)
seed=$(cd "$2" && pwd -P)
archive=$(realpath -e "$3")
source "$base/build/versions.env"
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
mkdir -p "$tmp/cache/tools" "$tmp/cache/downloads" "$tmp/bin"
cat > "$tmp/bin/curl" <<'MOCK'
#!/usr/bin/env bash
echo 'Unexpected network download in offline fixture' >&2
exit 98
MOCK
chmod +x "$tmp/bin/curl"
export PATH="$tmp/bin:$PATH"
run() { bash "$here/prepare-go-toolchain.sh" "$base" "$tmp/cache"; }
standard="$tmp/cache/tools/go"
versioned="$tmp/cache/tools/go-$GO_VERSION"
cached="$tmp/cache/downloads/go$GO_VERSION.linux-amd64.tar.gz"
# An installed toolchain is used as-is and no download files are made.
cp -al -- "$seed" "$standard" 2>/dev/null || cp -a -- "$seed" "$standard"
[[ $(run) == "$standard" && ! -e "$cached" ]]
# An older/unrecognized Go install is preserved. A finished partial outside
# the installed tree is promoted only after verifying its published checksum.
mv -- "$standard" "$versioned"
# A previous update can have only the versioned directory, for example
# after removing an older installation. Do not download or duplicate it.
[[ $(run) == "$versioned" && ! -e "$standard" && ! -e "$cached" ]]
mkdir "$standard"
printf 'old go\n' > "$standard/keep"
[[ $(run) == "$versioned" && $(cat "$standard/keep") == 'old go' && ! -e "$cached" ]]
mv -- "$versioned" "$tmp/previous"
printf 'not a Go archive\n' > "$cached"
! run 2>"$tmp/rejected.log"
grep -q 'failed verification' "$tmp/rejected.log"
[[ ! -e "$versioned" && $(cat "$cached") == 'not a Go archive' ]]
mv -- "$cached" "$tmp/corrupt.saved"
cp -- "$archive" "$cached.partial"
[[ $(run) == "$versioned" && $(cat "$standard/keep") == 'old go' && ! -e "$cached.partial" ]]
[[ "$(sha256sum < "$cached")" == "$GO_SHA256  -" ]]
[[ "$(bash "$base/build/input-digest.sh" "$versioned")" == "$GO_INPUT_TREE_SHA256" ]]
printf 'Go preparation cache reuse, interrupted archive recovery, and refusal checks: PASS\n'
