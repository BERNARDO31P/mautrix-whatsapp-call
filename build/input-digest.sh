#!/usr/bin/env bash
# Check the pinned Linux Go tree before running any program from it.
# The digest format remains path<NUL>F<raw SHA-256><NUL>, sorted by path.
set -Eeuo pipefail
[[ $# == 1 ]] || { echo 'Usage: input-digest.sh GO_TOOLCHAIN_DIRECTORY' >&2; exit 2; }
cd "$1"
export LC_ALL=C
# The checked Linux archive contains only directories and regular files.
if [[ -n $(find . ! -type d ! -type f -printf x -quit) ]]; then
    echo 'Unexpected entry in Go toolchain.' >&2
    exit 3
fi
digest=$(
    find . -type f -print0 | sort -z | xargs -0 -r sha256sum -- |
    awk '
        BEGIN { hex = "0123456789abcdef" }
        !/^[0-9a-f]+  \.\/.+/ || substr($0,65,4) != "  ./" { bad = 1; exit 3 }
        {
            printf "%s%cF", substr($0,69), 0
            for (i=1; i<=64; i+=2) {
                a=index(hex,substr($0,i,1)); b=index(hex,substr($0,i+1,1))
                if (!a || !b) { bad = 1; exit 3 }
                printf "%c", (a-1)*16 + b-1
            }
            printf "%c", 0
        }
        END { if (NR == 0 || bad) exit 3 }
    ' | sha256sum
)
printf '%s\n' "${digest%% *}"
