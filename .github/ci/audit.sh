#!/usr/bin/env bash
set -euo pipefail

# Use the upstream binary instead of rebuilding the auditor on every dispatch.
tools=$(mktemp -d)
trap 'rm -rf "$tools"' EXIT
name=cargo-audit-x86_64-unknown-linux-gnu-v0.22.2
curl -fsSL --proto '=https' --max-time 60 -o "$tools/audit.tgz" \
  "https://github.com/rustsec/rustsec/releases/download/cargo-audit%2Fv0.22.2/$name.tgz"
echo "ab28a1bdb54db4d5d8ad5981cf1f959410370b3d28250dbd35f6a44248620e39  $tools/audit.tgz" | sha256sum -c -
tar -xzf "$tools/audit.tgz" -C "$tools" --strip-components=1 "$name/cargo-audit"
"$tools/cargo-audit" audit --version
git clone --quiet --depth 1 https://github.com/RustSec/advisory-db.git "$tools/db"
echo "RustSec revision: $(git -C "$tools/db" rev-parse HEAD)"
"$tools/cargo-audit" audit --db "$tools/db" --no-fetch --deny unsound --deny yanked
