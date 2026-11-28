#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT/build/versions.env"
CACHE="${1:?cache}"
WORK="${2:?isolated work directory}"
JOBS="${3:?jobs}"
mkdir -p "$CACHE/downloads" "$WORK"
ARCHIVE="$CACHE/downloads/opus-${OPUS_VERSION}.tar.gz"
valid_archive() { [[ -f "$1" ]] && [[ "$(sha256sum "$1" | awk '{print $1}')" == "$OPUS_SHA256" ]]; }
if ! valid_archive "$ARCHIVE"; then
    TEMP="$(mktemp "$CACHE/downloads/.opus.XXXXXXXX")"
    trap 'rm -f -- "$TEMP"' EXIT
    curl --fail --location --retry 8 --retry-all-errors --retry-delay 3 --output "$TEMP" "https://downloads.xiph.org/releases/opus/opus-${OPUS_VERSION}.tar.gz"
    valid_archive "$TEMP" || { echo "Opus source checksum mismatch" >&2; exit 26; }
    mv -f "$TEMP" "$ARCHIVE"
    trap - EXIT
fi
# The cached archive or the just-promoted download was already verified.
# The release builder holds its shared cache lock throughout preparation.
build_opus() (
    local target="$1" jobs="$2" TREE="$WORK/$1"
    mkdir "$TREE"
    tar -xzf "$ARCHIVE" --strip-components=1 -C "$TREE"
    (
        cd "$TREE"
        local compiler compiler_path backend assembler driver toolchain_digest
        local host_args=()
        case "$target" in
            native) compiler=cc ;;
            musl) compiler=musl-gcc; host_args=(--host=x86_64-linux-musl) ;;
            *) return 26 ;;
        esac
        # Use compiler-object caching only for a resolvable GCC toolchain.
        # Hash the backend and assembler too: musl-gcc is a wrapper, not
        # the executable that actually generates machine code.
        if [[ "${MAUTRIX_WHATSAPP_CALL_OPUS_CACHE:-1}" == 1 ]] && command -v ccache >/dev/null; then
            compiler_path="$(command -v "$compiler" || true)"
            backend="$("$compiler" -print-prog-name=cc1 2>/dev/null || true)"
            assembler="$("$compiler" -print-prog-name=as 2>/dev/null || true)"
            driver="$(command -v gcc || true)"
            if [[ "$assembler" != /* ]]; then
                assembler="$(command -v "$assembler" || true)"
            fi
            if [[ -f "$compiler_path" && -f "$backend" && -f "$assembler" && -f "$driver" ]]; then
                # Compute once, rather than rereading large compiler binaries
                # for every individual cached object.
                toolchain_digest="$(sha256sum "$backend" "$assembler" "$driver" | sha256sum | awk '{print $1}')"
                printf '%s\n' "$OPUS_SHA256" "$toolchain_digest" > "$TREE/.opus-cache-toolchain"
                export CCACHE_DIR="$CACHE/opus-objects-v1/$target"
                export CCACHE_EXTRAFILES="$TREE/.opus-cache-toolchain"
                export CCACHE_CONFIGPATH=/dev/null
                export CCACHE_COMPILERCHECK=content
                export CCACHE_NODIRECT=1
                export CCACHE_SLOPPINESS=""
                compiler="ccache $compiler"
                echo "Opus $target: compiler object cache enabled (preprocessor mode)"
            fi
        fi
        if [[ "$compiler" != "ccache "* ]]; then
            echo "Opus $target: compiler object cache unavailable; compiling normally"
        fi
        CC="$compiler" ./configure "${host_args[@]}" --disable-shared --enable-static --disable-extra-programs --disable-doc
        make -j "$jobs" libopus.la
    )
    [[ -s "$TREE/.libs/libopus.a" ]] || { echo "Missing $target static Opus archive" >&2; exit 26; }
    [[ ! -e "$TREE/.libs/libopus.so" ]] || { echo "Unexpected shared Opus library" >&2; exit 26; }
)

# Independent codec builds can overlap configuration and compilation while
# keeping the total number of make jobs within the caller's budget.
if (( JOBS == 1 )); then
    build_opus native 1
    build_opus musl 1
else
    native_jobs=$(( (JOBS + 1) / 2 ))
    musl_jobs=$(( JOBS / 2 ))
    build_opus native "$native_jobs" &
    native_pid=$!
    build_opus musl "$musl_jobs" &
    musl_pid=$!
    status=0
    wait "$native_pid" || status=$?
    wait "$musl_pid" || status=$?
    (( status == 0 )) || exit "$status"
fi
