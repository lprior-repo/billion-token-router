#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
os=$(uname -s)
case "$os" in
    Linux|Darwin) ;;
    *) echo "Unsupported platform: $os" >&2; exit 1 ;;
esac
bin="$HOME/.local/bin"
mkdir -p "$bin"
stage=$(mktemp -d "$bin/.router.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
if [ "${SOURCE:-0}" = 1 ]; then
    cargo build --release --locked
    cp "${CARGO_TARGET_DIR:-target}/release/billion-token-router" "$stage/router"
else
    case "$os-$(uname -m)" in
        Linux-x86_64) target=x86_64-unknown-linux-gnu ;;
        Darwin-x86_64) target=x86_64-apple-darwin ;;
        Darwin-arm64) target=aarch64-apple-darwin ;;
        *) echo 'No prebuilt binary for this CPU; use SOURCE=1' >&2; exit 1 ;;
    esac
    releases=https://github.com/lprior-repo/billion-token-router/releases
    case "${BTR_VERSION:-latest}" in
        latest) base="$releases/latest/download" ;;
        *) base="$releases/download/$BTR_VERSION" ;;
    esac
    asset="billion-token-router-$target"
    curl -fsSL --proto '=https' "$base/$asset" -o "$stage/router"
    curl -fsSL --proto '=https' "$base/$asset.sha256" -o "$stage/checksum"
    if command -v sha256sum >/dev/null 2>&1; then
        sum=$(sha256sum < "$stage/router")
    else
        sum=$(shasum -a 256 < "$stage/router")
    fi
    if [ "$(cat "$stage/checksum")" != "${sum%% *}  $asset" ]; then
        echo "Checksum mismatch for $asset" >&2
        exit 1
    fi
fi
chmod 755 "$stage/router"
if [ "$os" = Darwin ]; then
    agents="$HOME/Library/LaunchAgents"
    label=com.surplus.billion-token-router
    domain="gui/$(id -u)"
    mkdir -p "$agents" "$HOME/.local/state/billion-token-router"
    home=$(printf '%s' "$HOME" | sed -e 's/\&/\&amp;/g;s/</\&lt;/g;s/>/\&gt;/g' -e 's/[\\&|]/\\&/g')
    sed "s|/Users/REPLACE_ME|$home|g" "launchd/$label.plist" > "$stage/$label.plist"
    plutil -lint "$stage/$label.plist"
    launchctl bootout "$domain/$label.scan" 2>/dev/null || true
    rm -f "$agents/$label-scan.plist"
    launchctl bootout "$domain/$label" 2>/dev/null || true
    mv -f "$stage/router" "$bin/billion-token-router"
    mv -f "$stage/$label.plist" "$agents/$label.plist"
    launchctl bootstrap "$domain" "$agents/$label.plist"
else
    units="$HOME/.config/systemd/user"
    state="$HOME/.local/state"
    mkdir -p "$units" "$state"
    for unit in billion-token-router-scan.timer billion-token-router-scan.service ai-deals-heartbeat.timer ai-deals.timer ai-deals-router.service ai-deals.service ai-deals-heartbeat.service; do
        if [ -f "$units/$unit" ]; then
            systemctl --user disable --now "$unit"
            rm -f "$units/$unit"
        fi
        systemctl --user reset-failed "$unit" 2>/dev/null || true
    done
    if [ -d "$state/ai-deals" ] && [ ! -e "$state/billion-token-router" ]; then
        mv "$state/ai-deals" "$state/billion-token-router"
    fi
    mv -f "$stage/router" "$bin/billion-token-router"
    install -m 644 systemd/user/billion-token-router.service "$units/"
    install -m 644 systemd/user/billion-token-router-refresh.service "$units/"
    install -m 644 systemd/user/billion-token-router-refresh.timer "$units/"
    systemctl --user daemon-reload
    systemctl --user enable billion-token-router.service
    systemctl --user restart billion-token-router.service
    systemctl --user enable --now billion-token-router-refresh.timer
fi
