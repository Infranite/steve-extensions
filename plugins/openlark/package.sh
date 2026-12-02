#!/usr/bin/env bash
# Builds the plugin for $TARGET and puts its archive's files under $STAGE (see the library's README).
set -euo pipefail
: "${TARGET:?the Rust target triple to build for}" "${STAGE:?the directory the archive is made from}" "${VERSION:?the version to build}"
export STEVE_PLUGIN_VERSION="$VERSION"
DIR="$(cd "$(dirname "$0")" && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-$DIR/target}"
cd "$DIR"
cargo build --release --locked --target "$TARGET" --bin steve-plugin-openlark
mkdir -p "$STAGE/bin"
install -m 0755 "$TARGET_DIR/$TARGET/release/steve-plugin-openlark" "$STAGE/bin/steve-plugin-openlark"
install -m 0644 README.md "$STAGE/README.md"
install -m 0644 NOTICE "$STAGE/NOTICE"
install -m 0644 assets/ATTRIBUTION.md "$STAGE/ATTRIBUTION.md"
install -m 0644 ../../LICENSE "$STAGE/LICENSE"
