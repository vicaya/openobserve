#!/usr/bin/env bash
# Builds the edge image: a static program with the minimal UI on Alpine.
# Usage: deploy/build/build-edge.sh [image]   (needs docker, musl-tools, g++, protoc, wasm-bindgen)
set -euo pipefail
cd "$(dirname "$0")/../.."

target=x86_64-unknown-linux-musl
out=${CARGO_TARGET_DIR:-target}/$target/release-edge
rustup target add "$target" wasm32-unknown-unknown
[ -f web-minimal/dist/index.html ] || (cd web-minimal && ./build.sh)

# musl-tools has no C++ compiler. The one C++ file in the build uses only C headers.
if [ -z "${CXX_x86_64_unknown_linux_musl:-}" ]; then
    # A fixed path, because a changed one makes cargo rebuild.
    export CXX_x86_64_unknown_linux_musl="${XDG_CACHE_HOME:-$HOME/.cache}/openobserve-musl-g++"
    mkdir -p "$(dirname "$CXX_x86_64_unknown_linux_musl")"
    printf '#!/bin/sh\nexec g++ -specs /usr/lib/x86_64-linux-musl/musl-gcc.specs -fno-exceptions -fno-rtti "$@"\n' \
        >"$CXX_x86_64_unknown_linux_musl"
    chmod +x "$CXX_x86_64_unknown_linux_musl"
fi

CXXSTDLIB_x86_64_unknown_linux_musl="" cargo build --locked --profile release-edge --target "$target" \
    --features mimalloc,minimal-ui --bin openobserve
docker build -t "${1:-openobserve:edge}" -f deploy/build/Dockerfile.edge "$out"
