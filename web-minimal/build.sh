#!/bin/bash
# Builds the UI into web-minimal/dist, or with "edge" as argument into dist-edge, for the small
# server in edge-server/. Needs the wasm32-unknown-unknown target of Rust, and
# wasm-bindgen-cli in the version of Cargo.lock.
set -euo pipefail
cd "$(dirname "$0")"

dist=dist${1:+-$1}
target=${CARGO_TARGET_DIR:-target}
version=$(grep -A1 '^name = "wasm-bindgen"$' Cargo.lock | sed -n 's/^version = "\(.*\)"/\1/p')
if [ "$(wasm-bindgen --version 2>/dev/null)" != "wasm-bindgen $version" ]; then
  echo "Run: cargo install --locked wasm-bindgen-cli --version $version" >&2
  exit 1
fi

cargo build --locked --release --target wasm32-unknown-unknown ${1:+--features "$1"}
rm -rf "$dist"
mkdir -p $dist/assets
wasm-bindgen --target web --no-typescript --remove-name-section --remove-producers-section --out-dir $dist/assets \
  "$target/wasm32-unknown-unknown/release/web_minimal.wasm"
cp style.css $dist/assets/style.css

# The server lets browsers keep assets/ forever, so a new version needs new names.
add_hash() {
  local hash
  hash=$(sha256sum "$dist/assets/$1" | cut -c1-12)
  mv "$dist/assets/$1" "$dist/assets/${1%.*}-$hash.${1##*.}"
  echo "${1%.*}-$hash.${1##*.}"
}
wasm=$(add_hash web_minimal_bg.wasm)
script=$(add_hash web_minimal.js)
style=$(add_hash style.css)
sed -e "s/STYLE/$style/" -e "s/SCRIPT/$script/" -e "s/WASM\"/$wasm\"/" index.html > $dist/index.html
du -sh "$dist"
