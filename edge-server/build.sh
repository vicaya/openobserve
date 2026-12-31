#!/usr/bin/env bash
# Builds the image of the small server: a static program with its UI on Alpine.
# With FEATURES=s3 it can keep its records on S3.
# With ARCH=arm64 it is for 64-bit Arm. This needs no Arm machine.
# Usage: edge-server/build.sh [image]   (needs docker, wasm-bindgen, and musl-tools with g++,
#        or for arm64 "pip install cargo-zigbuild")
set -euo pipefail
cd "$(dirname "$0")"

arch=${ARCH:-amd64}
case $arch in
    amd64) target=x86_64-unknown-linux-musl build=build ;;
    arm64) target=aarch64-unknown-linux-musl build=zigbuild ;;
    *) echo "ARCH must be amd64 or arm64" >&2; exit 1 ;;
esac
# Replaces the flags of ../.cargo/config.toml, which need a CPU with AES. Many small devices have
# none, such as the Raspberry Pi 4. The libraries detect AES and the like when they run.
export RUSTFLAGS="-C target-cpu=generic"
out=${CARGO_TARGET_DIR:-target}/$target/release
rustup target add "$target" wasm32-unknown-unknown
(unset RUSTFLAGS; ../web-minimal/build.sh edge)

# musl-tools has no C++ compiler. The one C++ file in the build uses only C headers.
if [ "$arch" = amd64 ] && [ -z "${CXX_x86_64_unknown_linux_musl:-}" ]; then
    # A fixed path, because a changed one makes cargo rebuild.
    export CXX_x86_64_unknown_linux_musl="${XDG_CACHE_HOME:-$HOME/.cache}/openobserve-musl-g++"
    mkdir -p "$(dirname "$CXX_x86_64_unknown_linux_musl")"
    printf '#!/bin/sh\nexec g++ -specs /usr/lib/x86_64-linux-musl/musl-gcc.specs -fno-exceptions -fno-rtti "$@"\n' \
        >"$CXX_x86_64_unknown_linux_musl"
    chmod +x "$CXX_x86_64_unknown_linux_musl"
fi

CXXSTDLIB_x86_64_unknown_linux_musl="" cargo "$build" --locked --release --target "$target" --features "${FEATURES:-}"
# Docker would also use a base image that it has for another platform.
base=$(sed -n 's/^FROM //p' Dockerfile)
if [ "$(docker image inspect --format '{{.Architecture}}' "$base" 2>/dev/null)" != "$arch" ]; then
    docker pull --platform "linux/$arch" "$base"
fi
docker build --platform "linux/$arch" -t "${1:-openobserve:edge-server}" -f Dockerfile "$out"
