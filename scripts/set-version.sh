#!/usr/bin/env bash
# Set the version in Cargo.toml and Cargo.lock.  scripts/set-version.sh 0.1.0
set -euo pipefail
cd "$(dirname "$0")/.."
sed -i "0,/^version = .*/s//version = \"$1\"/" Cargo.toml
sed -i "/^name = \"kairox-events\"$/{n;s/.*/version = \"$1\"/}" Cargo.lock
grep -q "^version = \"$1\"$" Cargo.toml && grep -A1 '^name = "kairox-events"$' Cargo.lock | grep -q "\"$1\"" || { echo "version not set"; exit 1; }
