#!/usr/bin/env bash
# Packages the Rust crates (rust/kdb-wire, rust/kdb-client) at a release version.
#
#   scripts/rust-release.sh VERSION OUT_DIR
#
# Sets the workspace version, and kdb-client's exact requirement on kdb-wire, to VERSION (a leading
# "v" is dropped), records it in Cargo.lock, then packages both crates - kdb-wire first, since
# kdb-client is verified against the kdb-wire just packaged, not one from crates.io - and copies
# the two .crate files to OUT_DIR. The checkout is left at VERSION, so a `cargo publish` that
# follows publishes exactly what was packaged. Nothing is published here.
set -euo pipefail

version="${1:?usage: rust-release.sh VERSION OUT_DIR}"
out="${2:?usage: rust-release.sh VERSION OUT_DIR}"
version="${version#v}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
cd "$(dirname "$0")/../rust"

# [workspace.package] version, and [workspace.dependencies] kdb-wire = { version = "=X", path = ... }.
sed -i.bak -E \
  -e '/^\[workspace\.package\]/,/^\[/ s/^version = "[^"]*"/version = "'"$version"'"/' \
  -e 's/^(kdb-wire = \{ version = ")=[^"]*(")/\1='"$version"'\2/' \
  Cargo.toml
rm -f Cargo.toml.bak
grep -q "^version = \"$version\"" Cargo.toml || { echo "rust/Cargo.toml: workspace version not set to $version" >&2; exit 1; }
grep -q "^kdb-wire = { version = \"=$version\"" Cargo.toml || { echo "rust/Cargo.toml: kdb-wire requirement not set to =$version" >&2; exit 1; }

# Only the workspace members' own entries change in the lockfile.
cargo update --workspace
# --allow-dirty: the version just written is the one uncommitted change, on purpose.
cargo package --workspace --all-features --allow-dirty

for crate in kdb-wire kdb-client; do
  cp "${CARGO_TARGET_DIR:-target}/package/$crate-$version.crate" "$out/"
done
echo "packaged kdb-wire and kdb-client $version into $out"
