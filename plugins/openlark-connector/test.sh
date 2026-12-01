#!/usr/bin/env bash
# The connector plugin's checks, as CI runs them.
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR/../openlark"
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --test connector
