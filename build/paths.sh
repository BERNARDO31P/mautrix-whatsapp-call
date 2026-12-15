#!/usr/bin/env bash
# User-visible project paths shared by the build and source packager.
project_downloads_root() {
    local downloads=""
    if command -v xdg-user-dir >/dev/null 2>&1; then
        downloads="$(xdg-user-dir DOWNLOAD 2>/dev/null)" || downloads=""
    fi
    if [[ "$downloads" != /* || "$downloads" == "$HOME" ]]; then
        downloads="$HOME/Downloads"
    fi
    printf '%s/mautrix-whatsapp-call\n' "${downloads%/}"
}
