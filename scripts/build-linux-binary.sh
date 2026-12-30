#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Builds the release binary for the Linux container image, inside a throwaway Rust container, and
# copies it to deploy/docker/tributary. The build cache lives in two named Docker volumes
# (`make clean` removes them) so the host's target directory is untouched.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TOOLCHAIN="$(sed -n 's/^channel *= *"\(.*\)"/\1/p' "$ROOT/rust-toolchain.toml")"
IMAGE="rust:${TOOLCHAIN}-bookworm"
# PlexSpaces is fetched by tag from GitHub inside the container; the cargo registry and git caches
# live in the named volume.
docker run --rm \
  -v "$ROOT:$ROOT" \
  -v tributary-cargo-registry:/usr/local/cargo/registry \
  -v tributary-linux-target:/build-target \
  -e CARGO_TARGET_DIR=/build-target \
  -w "$ROOT" "$IMAGE" \
  sh -c 'apt-get update -qq && apt-get install -y -qq protobuf-compiler cmake >/dev/null && cargo build --release -p tributary && cp /build-target/release/tributary /build-target/tributary.out'
CID="$(docker create -v tributary-linux-target:/build-target "$IMAGE")"
trap 'docker rm -f "$CID" >/dev/null' EXIT
docker cp "$CID:/build-target/tributary.out" "$ROOT/deploy/docker/tributary"
echo "built deploy/docker/tributary"
