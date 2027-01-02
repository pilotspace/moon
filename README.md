<p align="center">
  <img src="assets/banner.png" alt="Moon Banner" width="100%">
</p>

<p align="center">
  <strong>A Redis-compatible in-memory data store, written from scratch in Rust.</strong>
</p>

<p align="center">
  <a href="https://github.com/pilotspace/moon/releases/latest"><img src="https://img.shields.io/github/v/release/pilotspace/moon?label=version&color=blue" alt="Version"></a>
  <a href="https://crates.io/crates/moondb"><img src="https://img.shields.io/crates/v/moondb?label=moondb" alt="Rust SDK"></a>
  <a href="https://pypi.org/project/moondb/"><img src="https://img.shields.io/pypi/v/moondb?label=moondb" alt="Python SDK"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License"></a>
  <img src="https://img.shields.io/badge/single--node-production--grade-success" alt="Status">
  <img src="https://img.shields.io/badge/cluster-alpha-yellow" alt="Cluster status">
  <img src="https://img.shields.io/badge/rust-edition%202024-orange" alt="Rust">
  <img src="https://img.shields.io/badge/redis--compatible-RESP2%2FRESP3-red" alt="Protocol">
</p>

---

Moon is a clean-room Rust rewrite of a Redis-compatible in-memory data
store with first-class AI primitives. It speaks the Redis wire protocol
(RESP2/RESP3) and implements **250+ commands** — every standard Redis data
type plus native `FT.*` vector + BM25 search, `GRAPH.*` Cypher, `TXN.*`
cross-store ACID, workspaces, durable message queues, bi-temporal MVCC,
and an embedded web console. Any Redis client connects out of the box.

Primary target is **Linux** with io_uring (`monoio`); a `tokio` runtime is
available for portability. **macOS** is a first-class development platform
(kqueue via monoio); production should target Linux (see
[`docs/PRODUCTION-CONTRACT.md`](docs/PRODUCTION-CONTRACT.md) Tier 1/2).

> **Production-grade architecture, pre-1.0 maturity.** Single-node Moon is
> recommended for production caching, AI (vector / graph / feature-store)
> workloads, and Redis-compatible OLTP. **Multi-node clustering and
> multi-shard master PSYNC are alpha** — see
> [Production readiness](#production-readiness) for the honest GA matrix.
> Wire protocol and on-disk format are LTS as of v0.2
> ([`docs/STORAGE-FORMAT-V1.md`](docs/STORAGE-FORMAT-V1.md)); CLI flags may
> evolve until v1.0. [Open an issue](https://github.com/pilotspace/moon/issues)
> if something breaks.

## Contents

- [Why Moon](#why-moon) — the architecture in six bullets
- [Install](#install) — packages, one-liner, Docker, source
- [Quick start](#quick-start) — build, run, connect, config
- [Benchmarks](#benchmarks) — headline numbers ([full report →](BENCHMARK.md))
- [Moon vs Redis vs Valkey](#moon-vs-redis-vs-valkey) — pick the right one ([deep dive →](docs/comparison-valkey.md))
- [Features at a glance](#features-at-a-glance) — the full command surface
- [Web console](#web-console) — embedded 7-view UI
- [Production readiness](#production-readiness) — what's GA, what isn't
- [Documentation](#documentation) — the full doc map
- [Development](#development) · [Credits](#credits) · [License](#license)

## Why Moon

<p align="center">
  <img src="docs/images/diagrams/moon-platform-hero.png" alt="Moon — one engine, four data models: KV, vector, graph, and full-text on a thread-per-core shared-nothing core" width="100%">
</p>

See [Design Advantages](https://pilotspace.github.io/moon/design-advantages/) for the
full architecture story with diagrams — memory engine, persistence, vector, graph,
and how they compose.

- **Thread-per-core, zero shared state.** Each shard owns its event loop, DashTable, WAL writer, and Pub/Sub registry. No global locks; cross-shard dispatch is a lock-free SPSC channel.
- **Dual runtime.** Monoio (`io_uring` on Linux, `kqueue` on macOS) for peak throughput; Tokio for portability and CI. Same binary, feature-gated.
- **Forkless persistence.** RDB snapshots iterate DashTable segments incrementally — no `fork()`, no COW memory spike. AOF is a per-shard WAL v3 with batched fsync; the advantage over Redis grows with pipeline depth.
- **Tiered disk offload — for data AND engines.** Keys evicted under `maxmemory` spill to NVMe instead of being deleted, with async write and read-through; idle vector-index segments demote HOT→WARM (mmap)→COLD (unloaded stub, reload-on-search) and give the memory back — measured **−26% process RSS** on a 40K×768d corpus with identical search results after reload. 100% crash recovery across all tiers.
- **Multi-tenant isolation that's actually enforced.** Logical dbs get their own `FT.*`/graph/full-text indexes (db 1's indexes are invisible to db 0 — across shards, restarts, and recovery), per-db memory quotas (`--db-maxmemory`) with Redis-style deny-OOM semantics (shrink commands always pass — a tenant can never wedge itself), and workspace key-prefix namespaces on top.
- **Memory-optimized types — a win at every value size measured.** `CompactKey` (23-byte SSO), `CompactValue` (16-byte SSO with inline TTL), `HeapString`, B+ tree sorted sets, and per-request bumpalo arenas — no heap allocation for keys ≤23 B or values ≤12 B. Re-measured 2026-09-08 on Linux at `--shards 1` against **Redis 7.0.15/jemalloc**: **8–22% less memory per key at every size from 8 B to 1 KB**, on both x86_64 and aarch64 (0.78× at 8 B, 0.82× at 32 B, 0.86× at 256 B, 0.84× at 1 KB on x86), and idle RSS a tie (13.01 MB vs Redis 13.19 MB). This run **did not reproduce** two figures published from the 2026-09-04 run — "11–51% *more* at 32 B" and "empty-server RSS 1.7× Redis". The conditions differed: that run's oracle was **Redis 7.4.2**, this one's is 7.0.15, and on idle RSS it is the *Redis* side that disagrees (7.5–7.7 MB then, 13.19 MB now, same host class) — [#821](https://github.com/pilotspace/moon/issues/821) tracks it. Both measurements stand on the record. Full table, host and method: [BENCHMARK.md §3](BENCHMARK.md); the 2026-09-04 run is preserved in the [benchmark archive](docs/internal/benchmark-history.md) §3.
- **AI-native, in-core.** Vector search (HNSW + TurboQuant), BM25 full-text with three-way RRF hybrid fusion, a Cypher property-graph engine, cross-store ACID, workspaces, durable queues, and bi-temporal MVCC — one binary, no module loader.

<p align="center">
  <img src="assets/architecture-comparison.png" alt="Moon vs Redis Architecture" width="100%">
</p>

## Install

Moon ships signed, checksummed packages for Linux, macOS, and Windows. All artifacts are listed on the [latest release page](https://github.com/pilotspace/moon/releases/latest).

**Linux / macOS — one-liner** (detects OS/arch, verifies SHA256 against the signed `SHA256SUMS.txt`, installs to `~/.local/bin`; Linux x86_64 gets the io_uring `monoio` build, aarch64/macOS get `tokio`):

```bash
curl -fsSL https://raw.githubusercontent.com/pilotspace/moon/main/install.sh | sh
# pin: VERSION=v0.6.0 INSTALL_DIR=/usr/local/bin sh install.sh
```

**Windows — PowerShell** (installs `moon.exe` and adds it to PATH; not yet Authenticode-signed, so SmartScreen may prompt "Run anyway"):

```powershell
irm https://raw.githubusercontent.com/pilotspace/moon/main/install.ps1 | iex
```

**Debian / RHEL** — `.deb` and `.rpm` (amd64 + arm64) ship a systemd unit and `/etc/moon/moon.conf`:

```bash
sudo dpkg -i moon_<version>_arm64.deb     # or: sudo rpm -i moon-<version>-1.arm64.rpm
sudo systemctl enable --now moon
```

**Docker:**

```bash
docker run -p 6379:6379 ghcr.io/pilotspace/moon:latest
```

**Cargo** — add the [`moondb`](https://crates.io/crates/moondb) Rust client library to your project (`moondb = "0.2"`); build the server itself [from source](#quick-start).

**Homebrew** — a tap is planned for v0.2.x (formula template in [`packaging/homebrew/`](packaging/homebrew/)).

**Verify downloads** — every artifact is checksummed in `SHA256SUMS.txt` and signed with keyless [cosign](https://docs.sigstore.dev/) (`.sig` + Fulcio `.crt`):

```bash
cosign verify-blob SHA256SUMS.txt \
  --signature SHA256SUMS.txt.sig --certificate SHA256SUMS.txt.crt \
  --certificate-identity-regexp 'github.com/pilotspace/moon' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Quick start

### Build from source

```bash
git clone https://github.com/pilotspace/moon.git
cd moon
cargo build --release          # needs Rust stable (edition 2024) + cmake (for TLS)

# Defaults: bind 127.0.0.1:6379, single shard (best non-pipelined throughput)
./target/release/moon

# Production flags (--shards 0 = auto-detect from CPU count; changing the
# count on an existing AOF dir needs a migration — see
# docs/runbooks/shard-count-change.md)
./target/release/moon \
  --port 6379 --shards 8 \
  --appendonly yes --appendfsync everysec \
  --maxmemory 8g --maxmemory-policy allkeys-lfu
```

> `--maxmemory` is a **whole-instance** cap: with `--shards M`, each shard
> evicts against `maxmemory / M`, so total RSS converges on the value you
> set. Omit it and Moon auto-caps at ~80% of RAM with `allkeys-lru`
> (`--maxmemory 0` for unlimited).

### Config file

Moon reads a Redis-style config file (precedence: **CLI flags → conf file → defaults**):

```bash
cp packaging/moon.conf.example /etc/moon/moon.conf
./target/release/moon /etc/moon/moon.conf          # redis convention
./target/release/moon --config /etc/moon/moon.conf # or explicit flag
./target/release/moon /etc/moon/moon.conf --check-config  # validate, don't start
```

### Connect with any Redis client

```bash
redis-cli -p 6379
127.0.0.1:6379> SET hello world
OK
127.0.0.1:6379> HSET user:1 name Alice age 30
(integer) 2
127.0.0.1:6379> HEXPIRE user:1 3600 FIELDS 1 age    # per-field TTL (Valkey 9.0 parity)
1) (integer) 1
127.0.0.1:6379> FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA emb VECTOR HNSW 6 DIM 384 TYPE FLOAT32 DISTANCE_METRIC COSINE
OK
```

### Docker

Multi-stage [cargo-chef](https://github.com/LukeMathWalker/cargo-chef) build on a [distroless](https://github.com/GoogleContainerTools/distroless) runtime (~41 MB image):

```bash
docker build -t moon .
docker run -d -p 6379:6379 -v moon-data:/data moon moon --bind 0.0.0.0 --appendonly yes
```

See [docs/quickstart.mdx](docs/quickstart.mdx) for TLS setup, Docker Compose, and client-library examples.

### Python SDK — 10 lines to vector search

```bash
pip install moondb
```

```python
from moondb import MoonClient, encode_vector

client = MoonClient(host="localhost", port=6379, decode_responses=True)
client.vector.create_index("docs", dim=384, metric="COSINE", prefix="doc:")
client.hset("doc:1", mapping={"title": "Hello", "vec": encode_vector([0.1] * 384)})

for r in client.vector.search("docs", [0.1] * 384, k=5):
    print(r.key, r.score, r.fields)
```

Full tutorials in [examples/](examples/): [RAG](examples/rag-quickstart/), [Semantic Cache](examples/semantic-cache/), [GraphRAG](examples/graphrag/), [AI Agent Tools](examples/ai-agent-tools/).

## Benchmarks

Headline numbers vs Redis 7.0.15, measured 2026-09-08 on moon `ae6cd003`
(v0.8.9), co-located client/server. **Full methodology, both architectures, the
noise floors, and the v0.8.7 A/B are in [BENCHMARK.md](BENCHMARK.md)** and
[docs/benchmarks.md](docs/benchmarks.md). Eight months of prior runs — vector,
graph, full-text, and every superseded table — are preserved verbatim in the
[benchmark archive](docs/internal/benchmark-history.md).

### Peak throughput (Linux — GCE c3-standard-8 x86_64 and t2a-standard-8 aarch64, monoio io_uring, v0.8.9)

`--shards 1 --appendonly no --disk-offload disable`, `-c 50`, keys spread over
`-r 100000`, n=5 interleaved reps with Redis restarted and re-measured in every
rep as a live drift control.

| Workload                              |   Moon | Redis 7.0.15 |
|---------------------------------------|-------:|-------------:|
| Peak GET (c=50, p=64), x86_64         | 2.97M  | 1.83M (**1.62×**) |
| Peak SET (c=50, p=64), x86_64         | 2.01M  | 1.52M (**1.32×**) |
| Peak GET (c=50, p=64), aarch64        | 1.53M  | 0.95M (**1.60×**) |
| Peak SET (c=50, p=64), aarch64        | 1.32M  | 0.85M (**1.55×**) |
| Crash recovery (SIGKILL, 5K keys)     | 100%   | 100% (parity) |

> **These absolutes are lower than the 5.11M / 3.50M this table used to quote,
> and that is a change of workload, not a regression.** The older row was a
> v0.1.6 run ([archive](docs/internal/benchmark-history.md) §2.1) that drove
> `redis-benchmark`'s default *single hot key*, on a different Redis build whose
> `io-threads` setting it did not record; every row above spreads keys over
> `-r 100000`, the only distribution that measures a keyspace rather than one
> cache line, and key distribution alone moves these numbers by ~2×. The two are
> not comparable, so neither is quoted as a delta. On the question of whether the
> tree got slower, the direct answer is the v0.8.7 → main A/B on these same hosts
> on the same day: the six non-inlined families came back **+5 to +23%** (x86)
> and **+5 to +18%** (ARM) in raw ops/s, twelve rows of twelve on both, and GET
> and SET did not move. See "Change since v0.8.7"
> in [BENCHMARK.md §2](BENCHMARK.md).

> **Scope of the pipelined win — read before quoting these.** GET and plain
> `SET key value` are the two commands moon serves from an inline byte path that
> bypasses frame construction and the dispatch table. Those two win: **1.62× /
> 1.32×** on x86 and **1.60× / 1.55×** on ARM at p=64, **1.18–1.20×** at p=8.
> **Every other family measured — INCR, LPUSH, SADD, SPOP, HSET, ZADD — loses at
> p≥8, by 13–55%**: 0.62–0.81× at p=8 and 0.45–0.87× at p=64, on both
> architectures. The boundary is the fast path, not the engine: measured on
> v0.8.7, `SET k v` ran 2.08× Redis while `SET k v EX 100` — same work, one
> disqualifying option — ran 0.87×
> ([archive](docs/internal/benchmark-history.md) §2.12). At p=1 the two engines
> are roughly tied — 0.89–1.08× on x86, 0.77–1.05× on ARM. **Any summary quoting
> the GET number alone describes a two-command fast path, not the server.**

Those rows run `--appendonly no --disk-offload disable`. The default
configuration a user actually gets is **not** measured there; that gap and four
others are listed in [BENCHMARK.md §5](BENCHMARK.md).

Deep pipelines were always Moon's home turf; v0.5–v0.6 closed the two
classic gaps too:

- **Unpipelined (p=1) single-connection** — historically Redis's best case —
  now a Moon **win on both GCE architectures** with the shipped
  `--io-busy-poll-us 40` poll-mode park (`--profile standalone`, or the
  annotated [`conf/moon-standalone.conf`](conf/moon-standalone.conf), sets it
  for you): **1.19–1.21×** Redis on ARM (c4a Axion), **1.65–1.66×** on x86
  (c3), same-instance A/Bs, n=3 — **on dedicated cores**. Re-measured on
  ordinary shared-tenant GCE instances (v0.8.7,
  [archive](docs/internal/benchmark-history.md) §2.12) the same flag yields
  1.06–1.08× on x86 and nothing outside the noise floor on ARM,
  because the contention governor below correctly self-gates there. As of v0.8.1 the busy-poll **auto-gates on
  shared cores** (per-shard contention governor), so the preset is safe on any
  host — not just pinned ones. **This is a single-connection result and does
  not generalise to concurrency** — `--profile standalone` also sets
  `--shards 1`, and moon#772 measured it at **-80%** vs stock `--shards N` at
  200 concurrent connections (64,891 vs 332,779 ops/s, GCE t2a-standard-8).
  Use the preset for a handful of latency-sensitive connections (sessions,
  rate limiting); at dozens-to-hundreds of connections, stock `--shards N`
  (N = physical cores) is the throughput-correct choice.
- **Fully durable writes** (`appendfsync always`, p=16) went from 0.12× to
  **0.91× Redis** via per-batch group commit + coalesced writes, while
  `everysec` p=16 is a **1.32× win** (both measured 2026-07-08, GCE
  c3-standard-8, `--shards 2`; **not** re-measured on the current tree —
  [archive](docs/internal/benchmark-history.md) §7.3). `everysec`'s fsync runs off the writer on a
  background thread (redis's model), and each shard thread `write(2)`s its AOF
  records once per event-loop iteration *before* the replies that acknowledge
  them (redis's `beforeSleep`; moon#1266) — also from boot until the AOF writer
  first hands its file to the shard threads, and right after a `CONFIG SET
  appendfsync` from `always` to `everysec`, when each reply waits until the
  writer has written its record — so a `kill -9` loses no acknowledged write.
  Measured with SIGKILL 1 ms after the last ack, 20 reps per cell, `--shards` 1
  and 4, tokio and monoio (io_uring and epoll)
  (`tests/aof_everysec_kill9_1266.rs`, 2026-10-01, 4-vCPU Linux container):
  losses in 0 of 360 reps, down from 9 of 240 (writer-thread path) and 226 of
  240 before it; and with SIGKILL on the ack right after the first `PING` or
  right after leaving `always` (`tests/aof_shard_write_1266.rs`): 0 lost; and
  with SIGKILL during a rewrite (`tests/aof_kill_during_rewrite_1266.rs`): 0
  lost. See "What a process crash can lose under `everysec`" in
  [docs/production-guide.md](docs/production-guide.md). An OS crash or power
  loss can still lose up to ~1 s, or every write since a running rewrite began;
  use `appendfsync always` for zero
  acknowledged-write loss against those.
- **Vector time-to-index-green** (bulk load → searchable at target recall)
  beats Qdrant **1.6–2.3×** on GCE with the parallel HNSW build. Measured
  2026-07-08; not re-measured on the current tree —
  [archive](docs/internal/benchmark-history.md) §10.9.

### Per-key memory (Linux — `--shards 1`, measured 2026-09-08)

Against **Redis 7.0.15 built with jemalloc**. Fresh server per point, `-r 200000`
distinct keys, per-key = (loaded RSS − idle RSS) / `DBSIZE`, n=3, every row
checked against its arithmetic floor. Full table including 16/48/128 B, both
architectures, and the method: [BENCHMARK.md §3](BENCHMARK.md).

| Value size | Redis/key | Moon/key | Result |
|------------|----------:|---------:|--------|
| 8 B        | 125.1 B   |  97.9 B  | **Moon 22% less** |
| 32 B       | 158.3 B   | 130.6 B  | **Moon 17% less** |
| 64 B       | 178.8 B   | 163.9 B  | **Moon 8% less** |
| 256 B      | 421.7 B   | 362.2 B  | **Moon 14% less** |
| 1 KB       | 1,393.3 B | 1,164.6 B | **Moon 16% less** |
| Empty-server RSS | 13.19 MB | 13.01 MB | tie (0.99×) |

x86_64 figures; **aarch64 agrees** — 0.86× at 8 B, 0.92× at 64 B, 0.86× at
256 B, 0.84× at 1 KB, idle RSS 0.96× (11.43 vs 11.93 MB). The result does not
depend on the idle-RSS subtraction: Moon's *absolute* loaded RSS is lower at
every size too (1 KB values, x86: 210 MB vs 249 MB).

> **Two claims published from the 2026-09-04 run did not reproduce here, and
> both stay on the record.** That run reported Moon **11–51% worse at 32 B** and
> an empty-server RSS of **1.7× Redis**; measured directly at 16/32/48/128 B on
> 2026-09-08, Moon is **0.83× at 32 B — a 17% win**, and the two servers tie on
> idle RSS. The conditions differ: the earlier run's oracle was **Redis 7.4.2**,
> this one's is **7.0.15**, and on idle RSS it is the *Redis* side that moved
> (7.5–7.7 MB then, 13.19 MB now, same host class) —
> [#821](https://github.com/pilotspace/moon/issues/821) tracks that. Neither
> number is being called wrong; the newer one simply did not reproduce the older
> one. The 2026-09-04 tables, including the 4 KB row (16.4–17.2% Moon win) that
> was not repeated on 2026-09-08, are preserved in the
> [archive](docs/internal/benchmark-history.md) §3.
>
> **Scope:** `--shards 1`, string values, one key shape. Separately, at
> `--shards 8` on aarch64 the archive's §2.14 (2026-09-01) measures a **16% loss
> at 64 B and a 26% idle-RSS loss**, because the default config spawns four
> threads per shard. Nothing above contradicts that; it is a different
> configuration.

For **vector**, **graph**, **full-text**, and **hash-field TTL** benchmarks —
none of them re-measured on 2026-09-08 — see the dated carry-forward table in
[BENCHMARK.md §4](BENCHMARK.md) and the full
[archive](docs/internal/benchmark-history.md): vector vs Qdrant ingest **10×**
and search **2.7–3.4×** (2026-07-08, §10.9), graph 1-hop Cypher **2.34×** x86 /
**2.67×** ARM vs FalkorDB (2026-07-07, §11.9), full-text vs RediSearch
(2026-06-17, §12.3).
Hash-field TTL is a **feature** parity with Valkey, not a performance parity:
the three-way bench
([docs/perf/2026-05-27-hash-ttl-3way-bench.md](docs/perf/2026-05-27-hash-ttl-3way-bench.md))
measures Valkey 9.1.0 ahead of Moon on **every** HEXPIRE-family scenario —
5–10% at p=16, 4–8% at p=1, with HGETEX the lone exception at 0.99× — and
records that no command in that section shows Moon leading both Redis and
Valkey.

> Valkey is not yet head-to-head benched on this harness; its vendor-published
> 2.1M RPS (9 I/O threads, p=10) is quoted for context in the comparison below.

## Moon vs Redis vs Valkey

Three Redis-protocol servers, three bets. Moon competes on a **vertical
moat** — thread-per-core architecture and an AI-native in-core surface.
Valkey competes on a **horizontal moat** — Linux Foundation governance,
every major cloud, drop-in compatibility. Redis OSS is the upstream
reference; it left BSD for RSALv2/SSPLv1 in 2024, and Redis 8 added AGPLv3 as an option. Full traced review:
[`docs/comparison-valkey.md`](docs/comparison-valkey.md).

| Dimension                  | **Moon v0.8.9**                  | **Valkey 9.1.0**            | **Redis 8.6.1 (OSS)**     |
|----------------------------|----------------------------------|-----------------------------|----------------------------|
| Language / license         | Rust 2024 / Apache-2.0           | C99 / BSD-3 (LF TSC)        | C99 / RSALv2, SSPLv1 or AGPLv3 (since 8.0) |
| Threading                  | Thread-per-core, shared-nothing  | Main thread + ≤9 I/O threads | Single-threaded core      |
| I/O driver (Linux)         | io_uring (`monoio`)              | epoll                       | epoll                     |
| Snapshot                   | **Forkless** (segment COW)       | `fork()` + COW              | `fork()` + COW            |
| Vector / BM25 / graph      | **In-core** (HNSW+TQ, BM25, Cypher) | `valkey-search` module / no graph | Redis Query Engine, bundled since 8.0 / no graph |
| Cross-store ACID           | `TXN.BEGIN/COMMIT/ABORT`         | None                        | None                      |
| Hash-field TTL             | **Yes** (feature parity; 4–10% slower than Valkey) | **Yes** (9.0+)              | **Yes** (7.4+)            |
| Tiered NVMe offload        | **Yes** (KV under `maxmemory` + idle engine segments) | No (OSS)   | No (OSS)                  |
| Multi-tenant isolation     | **Per-db quotas + db-scoped indexes + workspaces** | ACL only  | ACL only                  |
| Multi-node cluster (GA)    | **Alpha** (single-node GA today) | **Production**              | **Production**            |
| Peak single-server GET     | **2.97M/s** (c3-8 x86_64, p=64, `-r 100000`, 2026-09-08) | 2.1M RPS (vendor, 9 I/O threads, p=10, 512 B) | 1.83M/s, Redis 7.0.15 (same harness and same run as Moon) |

- **Choose Moon** for single-node peak pipelined **GET/SET** throughput, per-key memory efficiency (8–22% less on x86 and 8–16% on ARM vs Redis 7.0.15, across 8 B – 1 KB, 2026-09-08), forkless snapshots, or AI-native workloads (vector / GraphRAG / hybrid retrieval) with cross-store ACID. **Not** for pipelined workloads dominated by anything other than GET/SET — every other family measured runs 0.45–0.87× Redis at p≥8.
- **Choose Valkey** for proven multi-node clusters, managed-cloud-only deployments, or strict Redis 7.2 module-ecosystem compatibility under LF governance.
- **Stay on Redis OSS** for existing RediSearch/RedisJSON/RedisBloom investments or Redis Enterprise features (CRDT active-active, Redis Flash).

## Features at a glance

| Category | Highlights |
|---|---|
| **Data types** | Strings, lists, hashes, sets, sorted sets, streams, HyperLogLog, bitmaps, JSON documents, vectors |
| **Persistence** | Forkless RDB v2, per-shard AOF (`always`/`everysec`/`no`), WAL v3 framing, tiered disk offload |
| **Networking** | RESP2/RESP3, HELLO negotiation, TLS 1.3 (rustls + aws-lc-rs), mTLS, pipelining, client-side caching |
| **Clustering** | 16,384 hash slots, gossip, MOVED/ASK, live slot migration, PSYNC2 replication ([clustering guide](docs/guides/clustering.mdx#replication)), majority-vote failover |
| **Scripting & security** | Lua 5.4 (EVAL/EVALSHA), ACL users/keys/channels/commands, protected mode |
| **Vector search** | `FT.CREATE`/`FT.SEARCH`/`FT.AGGREGATE`, HNSW + TurboQuant 1–8-bit, auto-indexing of hashes and JSON documents, hybrid dense+sparse+BM25 |
| **Full-text search** | BM25 inverted index, typo tolerance (Levenshtein-automata), TAG/NUMERIC fields, HIGHLIGHT/SUMMARIZE, three-way RRF fusion |
| **Graph engine** | 14 `GRAPH.*` commands, Cypher subset (MATCH/WHERE/RETURN/CREATE/DELETE/SET/MERGE), hybrid graph+vector, CSR segments, SIMD cosine, temporal-decay traversal |
| **Transactions** | `MULTI`/`EXEC` (atomic per shard; use a `{tag}` across keys) + `TXN.BEGIN`/`COMMIT`/`ABORT` (cross-store ACID with undo-log rollback) |
| **Isolation & quotas** | Db-scoped `FT.*`/graph/full-text indexes, per-db memory quotas (`--db-maxmemory`, `CONFIG SET db-maxmemory`) with deny-OOM shrink exemptions, truthful container-growth accounting |
| **Workspaces** | `WS CREATE`/`AUTH`/`LIST` — multi-tenant namespace isolation with transparent key prefixing |
| **Memory offload** | Idle vector segments HOT→WARM (mmap)→COLD (`--engine-offload-idle-secs`, `--segment-warm-after`); DEL/HDEL-correct across all tiers |
| **Message queues** | `MQ CREATE`/`PUSH`/`POP`/`ACK` — durable queues with dead-letter, triggers, WAL recovery |
| **Temporal / CDC** | Bi-temporal MVCC (`TEMPORAL.SNAPSHOT_AT`), PITR (library only; the server ignores `--recovery-target-*`, [#1327](https://github.com/pilotspace/moon/issues/1327)), `CDC.READ` change stream |
| **Web console** | 7-view React app embedded in the binary, served at `/ui/` |
| **Observability** | `INFO`, `SLOWLOG`, `COMMAND DOCS`, `OBJECT`, `DEBUG`, `MEMORY`, Prometheus metrics, structured `tracing` logs |

Full command list: [docs/commands.mdx](docs/commands.mdx) · Config flags: [docs/configuration.mdx](docs/configuration.mdx) · Architecture: [docs/architecture.mdx](docs/architecture.mdx).

## Web console

Moon ships an embedded web console — no separate install.

```bash
./target/release/moon --port 6379 --admin-port 9100 --shards 4
# open http://localhost:9100/ui/
```

| View | What it does |
|---|---|
| **Dashboard** | Real-time QPS, P50/P99 latency, memory, clients, keyspace (SSE @ 1 Hz) |
| **Browser** | Namespace tree, virtual-scrolled key list, type-specific editors |
| **Console** | Monaco editor with RESP + Cypher syntax, 233-command autocomplete, multi-tab |
| **Vectors** | 3D UMAP projection, HNSW layer overlay, KNN search with distance rings |
| **Graph** | Force-directed 3D layout, Cypher editor, node/edge inspector |
| **Memory** | Keyspace treemap, slowlog table, command stats |
| **Help** | Getting-started guide with seed examples |

Populate all views with
`python3 scripts/seed-console-fixtures.py --resp-port 6379 --admin-port 9100`
(seeds KV + 50K vectors + 10K graph nodes). For production auth, pass
`--console-auth-required --console-auth-secret … --console-cors-origin …
--console-rate-limit …`.

## Production readiness

Honest matrix of where Moon is today. Read alongside
[`docs/PRODUCTION-CONTRACT.md`](docs/PRODUCTION-CONTRACT.md) (machine-checkable
GA exit criteria) and [`docs/OPERATOR-GUIDE.md`](docs/OPERATOR-GUIDE.md)
(memory accounting, sizing, runbooks).

**Recommended for production today**

- **Single-node deployments** — Linux aarch64 (Tier 1) or x86_64 (Tier 2), `--shards N` master.
- **Read replication** — any `--shards N` master with `--shards 1` replicas (PSYNC2; multi-shard masters send one merged RDB + merged live stream, wired in v0.7). `WAIT` reflects real replica ACKs.
- **AI workloads** — vector, BM25, GraphRAG, semantic cache, hybrid retrieval. All in-core, all RDB/WAL durable, crash-recovery validated.
- **Cache + feature store** — honest durability modes (`always`/`everysec`/`no`), forkless snapshots, tiered NVMe offload under `maxmemory`.
- **Crash recovery** — 100% survived across 7 persistence configs and 5K-key SIGKILL workloads (RDB v2 + WAL v3 + multi-part AOF + cold tier).

**Not yet GA — avoid for production**

- **Multi-node clustering** (16K-slot gossip, MOVED/ASK, failover) — protocol code exists but **PSYNC2 atomic slot migration is not soak-tested**. Scheduled for a v0.2.x follow-up.
- **Multi-shard replicas** — replicas run `--shards 1`; scale reads with more replicas, not replica shards.
- **`CDC.SUBSCRIBE` push channel** and **zero-snapshot PITR (P3c)** — `CDC.READ` polling is ready; push/live-LSN are deferred.
- **GPU vector acceleration** (`gpu-cuda`) — kernel scaffold only.
- **Performance SLOs** in [`docs/PRODUCTION-CONTRACT.md`](docs/PRODUCTION-CONTRACT.md) are `[provisional]` until the 24-h HDR-histogram rig validates them. Treat the benchmarks above as point-in-time measurements, not committed SLOs.

**Operator gotchas** — multi-shard needs load (`clients ≥ 25 × shards` on
pipeline ≥ 16); bill on **RSS, not VSZ** (see
[OPERATOR-GUIDE memory accounting](docs/OPERATOR-GUIDE.md#memory-accounting));
for fair Redis/Valkey comparisons add `--disk-offload disable --appendonly no`.
Full list in [CLAUDE.md](CLAUDE.md) "Gotchas".

### The journey

**Moon's goal for v1.0: the self-hosted memory database for AI agents** — one
binary that popular agent libraries use unchanged, and that never loses a
memory or brings back a deleted one.

It builds on the goal from day one: a Redis-compatible server whose thread-per-core
architecture **measurably** out-scales Redis on multi-core hardware — without
giving up protocol compatibility or durability. The path there, release by
release and measurement by measurement (including the ideas that were
[benchmarked and thrown out](docs/journey.md#the-discipline-efficiency-is-what-survives-measurement)),
is written up in **[The Moon Journey](docs/journey.md)**.

![Moon vs Redis — the efficiency journey](docs/assets/journey-efficiency.png)

*Three efficiency curves that each crossed Redis parity — single-connection
p=1 latency (Redis's home turf) and `fsync=always` durable throughput — landing
with the v0.5.x busy-poll + group-commit work and held through v0.8.1, where the
O3 governor made the p=1 spin safe to deploy anywhere. Same-instance A/B vs
Redis 8.6.1.*

### Roadmap

| Milestone | Focus | Status |
|---|---|---|
| **v0.6.0** | Multi-db isolation (db-scoped indexes + per-db quotas + workspace hardening), tiered engine offload (WARM/COLD), `--profile standalone`, command-parity audit | **GA** |
| **v0.7.x** | Replication GA for multi-shard masters — `WAIT`/`ACK` across all six planes, 24 h kill-9 soak (zero acked-write loss) | **GA** |
| **v0.8.0** | One Storage Kernel — zero synced-write loss under kill -9 on every plane (46-cell crash matrix) + 10× RAM datasets under disk offload | **GA** |
| **v0.8.1** | Deploy-safe busy-poll (O3 contention governor auto-gates on shared cores) + single-shard tuning preset | **GA** |
| **v0.8.2** | Storage kernel unification — one value codec / spill pipeline / eviction entry point / accessor skeleton, millisecond-TTL fidelity fix, batched sync-eviction manifest fsyncs | **GA** |
| **v0.8.3** | Connection plane at scale — idle conns 56.5 → 3.25 KB (−94%, task-exit parking + idle downshift + TLS diet), loud maxclients, striped registry, c1M-ready (1 M idle ≈ 3.3 GB) | **GA** |
| **v0.8.4** | c1M follow-ups — TLS task-parking (47 → 26 KB idle), park/wake registry handoff, park-vs-error spin fix (RST'd parked conn no longer pins a shard) | **GA** |
| **v0.8.5** | Durability hardening — AOF rewrites never drop acked writes (overflow spill + exactly-once snapshot cut, adversarially verified), fail-loud WAL mid-chain tears, sticky append/fsync degraded latches, deep-review wave (LFU/LRU arithmetic, cluster election, silent-failure hardening) | **GA** |
| **v0.8.6** | Wire parity + multi-shard correctness — RESP3 type/shape fidelity across the reply surface, cross-shard two-key writes refuse instead of silently discarding, one blocking wake hook instead of eight, ACL enforced inside Lua and on the inline fast path, container subcommands published in COMMAND LIST/INFO/DOCS | **GA** |
| **v0.8.7** | `MULTI` queues every command — eight connection-intercept families (`CONFIG`, `CLIENT`, `ACL`, `CLUSTER`, `SCRIPT`, `WAIT`, `PUBSUB`, `AUTH`/`HELLO`) stop executing at queue time; blocking pops invalidate the key they served; three per-client teardown paths stop sweeping the whole collection (tracking table and pub/sub registry each under a lock every shard blocks behind) | **GA** |
| **v0.8.8** | Client-parity + search correctness — DEBUG DIGEST, DUMP/RESTORE and EVAL_RO wire-compatible with redis-server 8.6.1; FT.SEARCH finds ordinary words again (a 1298-word stoplist had been zeroing queries); FLUSHALL clears every database; ordinary keyspace commands skip 21 name-dependent intercept gates | **GA** |
| **v0.8.9** (current) | The propagation gate — a command must not write what it cannot propagate. A Lua `nil`/boolean/table argument is refused at the boundary instead of being half-applied by nine commands; `XADD` stops creating a stream it then rejects; and blocking pops (`BLPOP`/`BRPOP`/`BLMOVE`/`BZPOPMIN`/…) reach the AOF and replicas instead of being undone by the next restart | **GA** |
| **v0.9** | Agent libraries on hashes — RedisVL, LangChain and Mem0 work unmodified | planned |
| **v0.10** | JSON type and JSON indexing — LangGraph checkpoints and store work unmodified | planned |
| **v1.0** | Every [`PRODUCTION-CONTRACT.md`](docs/PRODUCTION-CONTRACT.md) GA box ticked, including the agent-memory rows | gate |
| **after v1.0** | Horizontal scale — cluster-on-monoio + multi-shard replicas; encryption at rest; trace export | paused until v1.0 |

Full history: [The Moon Journey](docs/journey.md) · [RELEASES.md](RELEASES.md) · [CHANGELOG.md](CHANGELOG.md).

## Documentation

📖 **Full documentation site: [pilotspace.github.io/moon](https://pilotspace.github.io/moon/)** — searchable, with every guide, runbook, and reference.

Start at [docs/index.md](docs/index.md), then follow the trail:

- **Get running** — [Quick start](docs/quickstart.md) · [Configuration](docs/configuration.md) · [Docker](docs/guides/docker.md) · [TLS](docs/guides/tls.md)
- **Understand it** — [The journey](docs/journey.md) · [Architecture](docs/architecture.md) · [Commands](docs/commands.md) · [Benchmarks](BENCHMARK.md) · [Storage format](docs/STORAGE-FORMAT-V1.md)
- **Build with it** — [SDKs](docs/guides/sdk.md) · [Full-text + vector search](docs/guides/full-text-search.md) · [Transactions](docs/guides/transactions.md) · [Workspaces](docs/guides/workspaces.md) · [Message queues](docs/guides/message-queues.md) · [Temporal](docs/guides/temporal.md)
- **Operate it** — [Operator guide](docs/OPERATOR-GUIDE.md) · [Production contract](docs/PRODUCTION-CONTRACT.md) · [Persistence](docs/guides/persistence.md) · [PITR](docs/guides/pitr.md) · [CDC](docs/guides/cdc.md) · [Clustering](docs/guides/clustering.md) · [Monitoring](docs/guides/monitoring.md) · [Runbooks](docs/runbooks/)
- **Trust it** — [Threat model](docs/THREAT-MODEL.md) · [Unsafe policy](UNSAFE_POLICY.md) · [References & papers](docs/references.md)

## Development

```bash
cargo test --lib                                            # unit tests
cargo fmt --check && cargo clippy -- -D warnings            # lint gate
cargo test --release                                        # full suite
./scripts/test-consistency.sh                               # 132 consistency tests vs Redis (1/4/12 shards)
./scripts/bench-production.sh                               # throughput vs Redis
cargo flamegraph --bin moon -- --port 6399 --shards 1       # profile a hot path
```

Coding rules — unsafe policy, hot-path allocation rules, lock discipline —
are in [CLAUDE.md](CLAUDE.md) and [UNSAFE_POLICY.md](UNSAFE_POLICY.md).
Contribution guide: [CONTRIBUTING.md](CONTRIBUTING.md).

## Credits

Moon stands on systems research and an open-source ecosystem. Headline credits:

- **[Dragonfly](https://github.com/dragonflydb/dragonfly)**, **[ScyllaDB/Seastar](https://github.com/scylladb/seastar)**, **[Garnet](https://github.com/microsoft/garnet)** — thread-per-core shared-nothing architecture.
- **[Dash (VLDB 2020)](https://www.vldb.org/pvldb/vol13/p1147-lu.pdf)** + **[Swiss Table / Abseil](https://abseil.io/about/design/swisstables)** — segmented hash table + SIMD probing behind `DashTable`.
- **[HNSW (arXiv 1603.09320)](https://arxiv.org/abs/1603.09320)** + **[TurboQuant (arXiv 2411.04405)](https://arxiv.org/abs/2411.04405)** — vector graph index and quantization for `FT.SEARCH`.
- **[BM25 (Robertson & Zaragoza 2009)](https://doi.org/10.1561/1500000019)** + **[RRF (Cormack et al., SIGIR 2009)](https://doi.org/10.1145/1571941.1572114)** — full-text ranking and hybrid fusion.
- **[HyperLogLog (Flajolet et al. 2007)](http://algo.inria.fr/flajolet/Publications/FlFuGaMe07.pdf)** + **[Ertl estimator (2017)](https://arxiv.org/abs/1702.01284)** — cardinality estimation (`PFCOUNT`).
- **[Monoio (ByteDance)](https://github.com/bytedance/monoio)** + **[io_uring (Axboe)](https://kernel.dk/io_uring.pdf)** — thread-per-core io_uring runtime.
- **[Redis Protocol Spec (RESP2/RESP3)](https://redis.io/docs/latest/develop/reference/protocol-spec/)** + **[Redis Cluster Spec](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)** — wire protocol and cluster semantics.

Full list with per-dependency rationale and paper summaries: **[docs/references.mdx](docs/references.md)**.

## License

[Apache License 2.0](LICENSE)
