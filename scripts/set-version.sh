#!/usr/bin/env bash
# Overwrite the package version in Cargo.toml and Cargo.lock.
#
# The publish workflow calls this to stamp the release tag at build time, so
# the checked-in source can keep a development version such as 0.0.1-dev while
# released binaries/images report the exact released version.
set -euo pipefail

ver="${1:?usage: set-version.sh <version>}"

# Cargo.toml: replace the version line inside [package] only.
awk -v v="$ver" '
  /^\[package\]/            { in_pkg = 1; print; next }
  /^\[/                     { in_pkg = 0 }
  in_pkg && /^version = "/  { sub(/^version = ".*"/, "version = \"" v "\""); print; next }
  { print }
' Cargo.toml > Cargo.toml.tmp
mv Cargo.toml.tmp Cargo.toml

# Cargo.lock: replace the version of the "rabta" package block.
sed -i "/^name = \"rabta\"$/{n;s/^version = \".*\"$/version = \"$ver\"/}" Cargo.lock

grep -q "^version = \"$ver\"$" Cargo.toml
grep -A1 '^name = "rabta"$' Cargo.lock | grep -q "^version = \"$ver\"$"
echo "Stamped version $ver"
