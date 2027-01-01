#!/usr/bin/env bash
# Install the pinned redis-server / redis-cli a hosted CI job diffs Moon against.
#
# The distro package is not an option on hosted runners: ubuntu-24.04 ships
# redis 7.0.15, and the client-compat waiver baseline and the oracle-backed
# integration suites were recorded against the 8.0.5 that the moon-dev VM's
# distro carries. A different oracle is a different answer key.
#
# Usage: scripts/ci-install-redis.sh <prefix>   (then put <prefix>/bin on PATH)
# The result is a plain directory, so a workflow can cache <prefix>, keyed on
# this file's hash.
set -euo pipefail

VERSION=8.0.5
# From https://github.com/redis/redis-hashes
SHA256=012bca956fc7151abc2281950e69768ee9c53ce4b36588772041675bc95fd313

prefix="${1:?usage: $0 <prefix>}"

if ! "$prefix/bin/redis-server" --version 2>/dev/null | grep -qF "v=$VERSION "; then
  work="$(mktemp -d)"
  trap 'rm -rf "$work"' EXIT
  curl -fsSL --retry 5 --retry-all-errors --connect-timeout 30 \
    -o "$work/redis.tar.gz" "https://download.redis.io/releases/redis-$VERSION.tar.gz"
  echo "$SHA256  $work/redis.tar.gz" | sha256sum -c -
  tar xzf "$work/redis.tar.gz" -C "$work"
  make -C "$work/redis-$VERSION" -j"$(nproc)" PREFIX="$prefix" install >"$work/build.log" 2>&1 \
    || { tail -50 "$work/build.log" >&2; exit 1; }
fi

"$prefix/bin/redis-server" --version
"$prefix/bin/redis-cli" --version
