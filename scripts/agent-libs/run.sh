#!/usr/bin/env bash
# Run the unmodified agent libraries against a moon binary on 1 and 4 shards.
#
#     scripts/agent-libs/run.sh ./target/release/moon
#     scripts/agent-libs/run.sh redis://127.0.0.1:6379   # a server already up
#
# A server given by URL is FLUSHED, and runs without the Mem0 check: the
# redis-py release Mem0 needs sends a command that Redis 8 itself refuses.
# VENVS (default target/agent-libs) keeps the two Python environments.
set -euo pipefail

TARGET="${1:?usage: run.sh <moon binary | redis:// URL>}"
HERE="$(cd "$(dirname "$0")" && pwd)"
VENVS="${VENVS:-$HERE/../../target/agent-libs}"
PORT="${PORT:-7460}"

venv() { # name requirements-file
    # A build cache that prunes target/ can leave half of one behind.
    "$VENVS/$1/bin/python" -m pip --version >/dev/null 2>&1 || python3 -m venv --clear "$VENVS/$1"
    "$VENVS/$1/bin/python" -m pip install -q --disable-pip-version-check -r "$HERE/$2"
}
venv libs requirements.txt

if [[ "$TARGET" == redis://* ]]; then
    exec "$VENVS/libs/bin/python" "$HERE/check.py" "$TARGET" redisvl langchain langgraph
fi
venv mem0 requirements-mem0.txt

PID="" DIR=""
stop() {
    [ -z "$PID" ] || { kill "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; }
    [ -z "$DIR" ] || rm -rf "$DIR"
    PID="" DIR=""
}
trap stop EXIT

failed=0
for shards in 1 4; do
    echo "== $shards shard(s)"
    DIR="$(mktemp -d)"
    "$TARGET" --port "$PORT" --shards "$shards" --dir "$DIR" >"$DIR/log" 2>&1 &
    PID=$!
    for _ in $(seq 100); do
        (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && break
        kill -0 "$PID" 2>/dev/null || break
        sleep 0.1
    done
    # Another server on the port would answer in moon's place.
    kill -0 "$PID" 2>/dev/null || { cat "$DIR/log"; echo "moon did not start"; exit 1; }
    url="redis://127.0.0.1:$PORT"
    ok=1
    "$VENVS/libs/bin/python" "$HERE/check.py" "$url" redisvl langchain langgraph || ok=0
    "$VENVS/mem0/bin/python" "$HERE/check.py" "$url" mem0 || ok=0
    if [ "$ok" = 0 ]; then failed=1; tail -n 40 "$DIR/log"; fi
    stop
done
exit "$failed"
