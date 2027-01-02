---
title: "Redis Compatibility"
description: "Moon's Redis protocol and command compatibility matrix"
---

# Redis Compatibility

Moon implements a large subset of the Redis command surface with wire-level compatibility for RESP2 and RESP3. This document tracks known incompatibilities.

## Protocol Compatibility

| Protocol | Status |
|---|---|
| RESP2 | Full |
| RESP3 (HELLO 3) | Full |
| Inline commands | Full |
| Pipelining | Full |
| MULTI/EXEC | Full on one shard; see [Transactions over several shards](#transactions-over-several-shards) |
| Pub/Sub (RESP2 push) | Full |
| Pub/Sub (RESP3 push framing) | Partial — RESP2 framing used even under RESP3 |

## Client Compatibility Matrix

| Client | Language | Status | Notes |
|---|---|---|---|
| redis-py | Python | Tested in CI | Basic ops, pipelines, INFO parsing |
| go-redis | Go | Tested in CI | Basic ops, hash, pipelines |
| redis-rs | Rust | Used in integration tests | Full coverage |
| jedis | Java | Planned | |
| lettuce | Java | Planned | |
| ioredis | Node.js | Planned | |
| StackExchange.Redis | C# | Planned | |
| hiredis | C | Planned | |

## Known Incompatibilities

The command registry (`src/command/metadata.rs`) is the source of truth: 258
commands as of this writing, each with an arity, read/write flag, and ACL
category, checked by `cargo test command::metadata::tests`. The table below
is regenerated against that registry — previous editions of this doc
incorrectly listed `WAIT` and `FUNCTION *` as unimplemented; both are live.

### Commands

| Command | Status | Detail |
|---|---|---|
| `DEBUG DIGEST` | Not implemented | Use DBSIZE for parity checks |
| `DEBUG OBJECT` | Implemented | Redis-compatible one-line summary (encoding/refcount/serializedlength) |
| `ACL LOG` | Implemented | Real entries pushed from every command-dispatch path (single/sharded/monoio handlers) on auth/perm failures; `ACL LOG RESET` clears the ring |
| `CLIENT LIST` / `CLIENT INFO` | Implemented, some fields are placeholders | Full Redis field set is present (`id`, `addr`, `laddr`, `fd`, `name`, `age`, `idle`, `flags`, `db`, `sub`, `psub`, `ssub`, `multi`, `watch`, `qbuf*`, `argv-mem`, `multi-mem`, `tot-net-in/out`, `rbs`, `rbp`, `obl`, `oll`, `omem`, `tot-mem`, `events`, `cmd`, `user`, `redir`, `resp`, `lib-name`, `lib-ver`) so key=value parsers never choke on a missing key, but `laddr`, `tot-net-in/out`, `rbs`/`rbp`/`obl`/`oll`/`omem`, `cmd`, and `events` are not yet wired to live per-connection data (honest placeholder values, not real telemetry). `redir` and the tracking flag char track `CLIENT TRACKING` state landing separately. |
| `WAIT` | Implemented | Single-node: returns immediately (no replicas to wait for) |
| `OBJECT HELP` | Implemented | |
| `BITFIELD_RO` | Implemented | GET-only; rejects SET/INCRBY/OVERFLOW |
| `SORT_RO` | Implemented | Rejects STORE |
| `GEORADIUS_RO` | Implemented | Rejects STORE/STOREDIST (the base `GEORADIUS` doesn't implement STORE either — translates to GEOSEARCH internally) |
| `GEORADIUSBYMEMBER_RO` | Implemented | Rejects STORE/STOREDIST (same STORE caveat as `GEORADIUS_RO`) |
| `FUNCTION *` | Implemented | FCALL/FUNCTION LOAD/DELETE/LIST/DUMP/FLUSH/STATS via the Lua sandbox |

### Explicit Non-Goals

These commands are deliberately not implemented — not oversights:

| Command | Rationale |
|---|---|
| `PFDEBUG` | HyperLogLog internals-inspection command; no debugging surface to expose (Moon's HLL implementation isn't the dense/sparse Redis encoding this command introspects) |
| `PFSELFTEST` | Internal Redis HLL self-test with no external behavioral contract; nothing for a compatible server to reproduce |
| `FAILOVER` | Requires a primary/replica replication topology Moon doesn't have (single-node + cluster-mode sharding, no leader-initiated failover handshake) |
| `MODULE *` | Moon ships equivalent functionality (vector search, graph, JSON-like structures) as native compiled features rather than a dynamically loaded C module ABI |
| `SENTINEL *` | Moon's HA story is cluster mode + external orchestration (k8s/systemd), not Sentinel's gossip-based failover protocol |

### Behavior Differences

1. **RESP3 Pub/Sub push messages** — Moon uses RESP2 framing for pub/sub messages even when HELLO 3 is negotiated. Clients that strictly require RESP3 push framing for pub/sub may not work correctly.

2. **Cluster mode** — Available but not GA-hardened. Deferred to v0.2+.

3. **Persistence format** — Moon uses its own RDB format (magic `MOON`, not `REDIS`). Redis RDB files cannot be loaded directly; use RESP-based migration (e.g., `redis-cli --rdb` + replay).

4. **Memory reporting** — `INFO memory` sections may report different field names than Redis 7.x.

5. **CONFIG GET/SET** — Subset of Redis config parameters supported. Unrecognized parameters return empty rather than error.

## Vector Search (RediSearch Subset)

| Command | Status |
|---|---|
| `FT.CREATE` | Implemented (HNSW, TurboQuant; `FLAT` is accepted and served near-exact; `SCORE` other than 1 is refused; `ON HASH` and `ON JSON`; `STOPWORDS 0` but no custom list) |
| `FT.DROPINDEX` | Implemented |
| `FT.INFO` | Implemented |
| `FT.SEARCH` | Implemented (KNN, `VECTOR_RANGE`, tag/numeric/text filters with negation, `RETURN`, `SORTBY`, `LIMIT`; no default `LIMIT`) |
| `FT.COMPACT` | Implemented |
| `FT.AGGREGATE` | Implemented (`GROUPBY`/`REDUCE`/`SORTBY`/`LIMIT`, scatter-gather across shards; `LOAD`; `FILTER` with comparisons, `exists()`, `!`, `&&`, `\|\|`; `WITHCURSOR`; `APPLY` and `PARAMS` are refused) |
| `FT.CURSOR` | Implemented (`READ`, `DEL`). A cursor ends after 300 s idle or `MAXIDLE`; at most 1,024 are open at once |
| `FT.ALTER` | Not implemented |

### Agent libraries

These run unmodified, checked in CI on 1 and 4 shards (`scripts/agent-libs/`):

| Library | What is checked |
|---|---|
| RedisVL | filtered vector search, semantic cache, message history |
| LangChain (`langchain-redis`) | vector store |
| LangGraph (`langgraph-checkpoint-redis`) | checkpointer and shallow checkpointer, store with vector search, expiry, each also through asyncio |
| Mem0 | memory store (`redisvl==0.5.2`, which its Redis store needs) |

## JSON (RedisJSON)

All `JSON.*` commands work, with both path syntaxes (`$.a[*]`, filters, slices, and the older `.a`). Replies were compared with Redis 8.12. What differs:

- `JSON.GET` with several paths answers them in the order they were asked for.
- A path that names one value twice (`$[0,0]`) selects it once. Redis repeats it.
- `<` and `>` in a path filter match no booleans. Redis orders false before true.
- `JSON.RESP` shows a number as the document has it (`3.0`, `1e20`). Redis shows `3` and `1e+20`.
- `JSON.NUMMULTBY` and `JSON.NUMINCRBY` change nothing when one of the results is too large. Redis keeps the changes before it.
- Removing a field keeps the order of the others. Redis moves the last field into its place.
- A write that would nest a document deeper than 127 levels is an error. Redis answers nil for `JSON.SET` and `JSON.MERGE`.
- `JSON.MSET` that answers an error stores nothing when its keys share a shard.
- `JSON.MSET` whose keys live on different shards is not atomic: if one key is refused, others may already be written.
- `COPY` of a document to a key on another shard is refused; give the keys a common `{tag}`.
- `JSON.NUMINCRBY` and `JSON.NUMMULTBY` with an older-style path (`..a`) answer only the last number on RESP3, as on RESP2. There Redis answers every match, with null for what is not a number.
- `FT.AGGREGATE ... GROUPBY` shows the grouped value plainly in `DIALECT 3` (`9`, where Redis shows `[9]`).
- `HIGHLIGHT` does not tag a word that holds an escaped punctuation character (`hello\-world`). The document is still found.
- A numeric field of a JSON index does not hold an array of several numbers.

## Transactions over several shards

With `--shards` above 1, the keys of a `MULTI` can live on different shards. Moon then runs the commands shard by shard. No other client sees half of one shard's part, but it can see that part before the next has run. A crash can keep some commands and lose others; within a shard it loses only the last ones. Give the keys a common `{tag}` when the transaction must be atomic as a whole.

`EXEC` still answers `CROSSSLOT` and runs nothing when such a transaction uses `WATCH`, a script, a graph command, a command without a key, `SORT` with a `BY` or `GET` pattern, or one command whose own keys are on several shards. `--multi-exec-cross-shard refuse` makes it answer that for every transaction over several shards.

---

*Last updated: 2026-07-10 — H-4 doc reconciliation: `FT.AGGREGATE` corrected from "Not implemented" to "Implemented". It is dispatched from `src/command/vector_search/ft_aggregate.rs` / `src/text/aggregate.rs` through a linear `else-if` chain in `src/command/mod.rs` and the sharded/monoio `FT.*` handlers (`src/server/conn/handler_{single,sharded,monoio}/ft.rs`) — reachable on both the read and write dispatch paths, single-shard and multi-shard. It intentionally has **no entry in the `phf` `COMMAND_META` table** in `src/command/metadata.rs` (a documented design choice — see the module doc comment atop `ft_aggregate.rs`), so `COMMAND INFO FT.AGGREGATE` / `COMMAND DOCS FT.AGGREGATE` return no metadata even though the command itself executes normally. Requires the `text-index` feature, which has been a **default** Cargo feature since v0.6.0.*
*Previously updated: 2026-07-08 — v0.6.0 WS1 command-parity audit (regenerated against `src/command/metadata.rs`; fixed stale WAIT/FUNCTION/ACL LOG/CLIENT LIST/OBJECT HELP claims, added BITFIELD_RO/SORT_RO/GEORADIUS_RO/GEORADIUSBYMEMBER_RO, documented explicit non-goals)*
