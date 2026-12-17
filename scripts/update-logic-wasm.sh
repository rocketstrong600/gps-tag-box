#!/usr/bin/env bash
# Rebuild box_logic.wasm in a gps-tag-server checkout and vendor it as the
# factory-default logic embedded in this binary (assets/box_logic.wasm).
#
# Usage: scripts/update-logic-wasm.sh [path/to/gps-tag-server]   (default: ../gps-tag-server)
set -euo pipefail

box_dir="$(cd "$(dirname "$0")/.." && pwd)"
server_dir="$(cd "${1:-$box_dir/../gps-tag-server}" && pwd)"
wasm="$server_dir/crates/box-logic/target/wasm32-unknown-unknown/release/box_logic.wasm"

rev="$(git -C "$server_dir" rev-parse HEAD)"
# Uncommitted guest or ABI changes are fine for local testing; mark them so the
# vendored module is not mistaken for that commit's build.
if [[ -n "$(git -C "$server_dir" status --porcelain -- crates/box-logic crates/box-proto)" ]]; then
	rev="$rev-dirty"
	echo "warning: crates/box-logic or crates/box-proto has uncommitted changes" >&2
fi

(cd "$server_dir" && nix develop -c cargo build \
	--manifest-path crates/box-logic/Cargo.toml --release --target wasm32-unknown-unknown)

install -m 0644 "$wasm" "$box_dir/assets/box_logic.wasm"
{
	echo "source: gps-tag-server $rev"
	echo "sha256: $(sha256sum "$box_dir/assets/box_logic.wasm" | cut -d' ' -f1)"
} > "$box_dir/assets/box_logic.wasm.txt"

cat "$box_dir/assets/box_logic.wasm.txt"
echo "Verify against this host's ABI: cargo --config .cargo/local-deps.toml test"
