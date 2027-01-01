#!/usr/bin/env bash
# Fail unless moon's shards really run on io_uring on THIS host.
#
# monoio probes for io_uring and falls back to epoll without a word, so a
# runner whose kernel or policy refuses io_uring would still turn the monoio
# job green while never executing the driver that ships. This asks the kernel
# instead of trusting the runner label, by counting the `anon_inode:[io_uring]`
# descriptors a live server holds.
#
# The count is compared against a control started with `--io-driver epoll`:
# moon opens rings besides the shard drivers', so "some rings" is true even
# when every shard is on epoll. The default server must hold one more
# per shard than the control does, plus the listener thread's. Counting the
# listener is what keeps its ring from standing in for a shard that fell back.
#
# Usage: scripts/ci-assert-uring.sh <moon-binary>
set -euo pipefail

bin="${1:?usage: $0 <moon-binary>}"
port="${PORT:-6497}"
shards=2
dir="$(mktemp -d)"
pid=""
stop() { [ -z "$pid" ] || { kill -9 "$pid" && wait "$pid"; } 2>/dev/null || true; pid=""; }
trap 'stop; rm -rf "$dir"' EXIT

echo "host: $(uname -rm), io_uring_disabled=$(cat /proc/sys/kernel/io_uring_disabled 2>/dev/null || echo n/a)"
if [ -n "${MOON_NO_URING:-}${MONOIO_FORCE_LEGACY_DRIVER:-}" ]; then
  echo "error: this environment forces the epoll driver" >&2
  exit 1
fi

# rings <name> [moon args...]: start moon, set $count to the rings it holds.
rings() {
  local name="$1" up=""; shift
  mkdir "$dir/$name"
  "$bin" --port "$port" --shards "$shards" --dir "$dir/$name" --disk-free-min-pct 0 "$@" \
    >"$dir/$name.log" 2>&1 &
  pid=$!
  for _ in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then up=1; break; fi
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  if [ -z "$up" ] || ! kill -0 "$pid" 2>/dev/null; then
    echo "error: moon ($name) never started listening on port $port" >&2
    tail -20 "$dir/$name.log" >&2
    exit 1
  fi
  sleep 2 # let every shard thread finish building its runtime
  count="$(find "/proc/$pid/fd" -lname 'anon_inode:\[io_uring\]' | wc -l)"
  stop
}

rings control --io-driver epoll; control="$count"
rings default; default="$count"
echo "io_uring descriptors: default=$default, --io-driver epoll=$control, shards=$shards"
want=$((shards + 1)) # one per shard, one for the listener
if [ $((default - control)) -lt "$want" ]; then
  echo "error: want $want more than the control; at least one runtime is on the epoll fallback" >&2
  exit 1
fi
echo "ok: the shards run on io_uring"
