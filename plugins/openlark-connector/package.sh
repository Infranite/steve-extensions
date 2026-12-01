#!/usr/bin/env bash
# Builds the connector plugin for $TARGET and puts its archive's files under $STAGE (see the library's README).
set -euo pipefail
: "${TARGET:?the Rust target triple to build for}" "${STAGE:?the directory the archive is made from}" "${VERSION:?the version to build}"
export STEVE_PLUGIN_VERSION="$VERSION"
DIR="$(cd "$(dirname "$0")" && pwd)"
SRC="$DIR/../openlark"
TARGET_DIR="${CARGO_TARGET_DIR:-$SRC/target}"
cargo build --manifest-path "$SRC/Cargo.toml" --release --locked --target "$TARGET" --bin steve-plugin-openlark-connector
mkdir -p "$STAGE/bin"
install -m 0755 "$TARGET_DIR/$TARGET/release/steve-plugin-openlark-connector" "$STAGE/bin/steve-plugin-openlark-connector"
install -m 0644 "$DIR/README.md" "$STAGE/README.md"
install -m 0644 "$DIR/../../LICENSE" "$STAGE/LICENSE"
