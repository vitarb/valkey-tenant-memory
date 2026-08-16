# Tenant memory accounting evaluation

Date: 2026-08-16

Valkey core implementation: [`vitarb/valkey@ad0eb5abe`](https://github.com/vitarb/valkey/commit/ad0eb5abe),
with final cleanup in
[`4aaf7a516`](https://github.com/vitarb/valkey/commit/4aaf7a516) on branch
[`valkey-tenant-memory`](https://github.com/vitarb/valkey/tree/valkey-tenant-memory).
No upstream pull request was opened.

## Decision

This design is viable, with an important qualification: it is a standalone
module plus a small Valkey server-event extension, not a module that can run
accurately on an unmodified Valkey release.

The recommended architecture is:

1. Valkey coalesces each key's sampled allocation before and after an execution
   unit and emits a generic `KeyMemoryDelta` module event.
2. The external module maps the key to a configured tenant prefix and updates
   aggregate counters synchronously.
3. Existing flush, swap, loading, and async-replication events handle keyspace
   lifecycle transitions.

This is preferable to a background scan. It has bounded memory independent of
key count, produces immediately queryable counters, does not load replicas with
periodic scans, and naturally rebuilds from RDB/AOF loading. A pure stock-Valkey
module is not sufficient: command filters cannot reliably observe final memory
after every mutation, active expiry, eviction, module write, script, stream
consumer-group update, or internal representation change.

The module was rewritten in Rust. Keeping that rewrite is recommended. The
accounting state machine, safe reconfiguration rules, binary-prefix handling,
property tests, and response construction are substantially clearer than in
the original C prototype. Unsafe Rust is limited to a small event-ABI bridge
needed until the official SDK publishes the new event binding. The project uses
the official [`valkeymodule-rs`](https://github.com/valkey-io/valkeymodule-rs)
SDK; the official [`valkey-bloom`](https://github.com/valkey-io/valkey-bloom)
module is also a useful Rust-module precedent.

## What changed in Valkey

The core patch adds one generic API, independent of tenant policy:

```c
ValkeyModuleEvent_KeyMemoryDelta

typedef struct ValkeyModuleKeyMemoryDelta {
    uint64_t version;
    ValkeyModuleString *key; /* borrowed for the callback */
    uint64_t old_bytes;
    uint64_t new_bytes;
    int32_t dbnum;
    int32_t old_exists;
    int32_t new_exists;
} ValkeyModuleKeyMemoryDelta;
```

Event semantics:

- one event per changed key per outer execution unit;
- transactions, Lua scripts, functions, and nested calls are coalesced;
- no event if existence and the sampled allocation are unchanged;
- default five-element sampling matches `MEMORY USAGE` machinery;
- `FLUSHDB`, `FLUSHALL`, and `SWAPDB` use existing module events;
- loaded RDB keys emit creation deltas so counters rebuild without scanning.

The subscriber check is inline. With no listener, normal mutations take only a
predictable branch and allocate no state. With a listener, the common one-key
case reuses a bounded SDS buffer; a temporary dictionary is allocated only for
multi-key execution units. String sizing has a direct fast path. Aggregate
values whose incremental rehash can complete on a read are tracked only while
that uncommon rehash is active.

The production tenant module itself is not in the Valkey tree. Valkey contains
only a generic test module and Tcl integration coverage for the new API.

The final core cleanup keeps the public event unchanged while narrowing its
implementation: a single key-delta listener count replaces a generalized
per-event count array, and the fixed five-sample policy is private behind
`objectComputeSizeForDelta()`. Testing also found an AOF-specific execution
boundary issue. AOF replay invokes command procedures directly, so pending key
deltas were previously finalized only after loading ended and could retain one
snapshot per touched key for the duration of replay. Valkey now finalizes the
delta after each replayed command, while the loading event is active. This
keeps module activity counters from treating recovery as traffic and bounds
temporary tracking state during large AOF loads.

## Standalone module behavior

The registry accepts canonical unpadded base64url configuration while reporting
and matching raw binary prefixes. Prefixes must be nonempty, unique, and
prefix-free. A compact byte trie makes matching proportional to key-prefix
length, not tenant count. Database 0 has an allocation-free counter fast path;
only used nonzero databases occupy a sparse map.

The reporting surface is:

- `TENANTMEM.USAGE <prefix> [DB <id>|ALL]`
- `TENANTMEM.UNMATCHED [DB <id>|ALL]`
- `TENANTMEM.STATS <prefix>`
- `TENANTMEM.LIST <cursor> [COUNT <n>] [DB <id>|ALL]`
- `TENANTMEM.SCRAPE <cursor> [COUNT <n>] [GENERATION <expected>]`
- `TENANTMEM.STATUS`
- `INFO tenantmem_tenant_memory`
- ACL category `@tenant-memory`

The module refuses loading after data already exists. Removing a prefix with
tracked keys is rejected. Adding a prefix while unmatched keys exist is also
rejected, because doing so could reclassify historical keys without a scan.
These restrictions turn otherwise silent accounting drift into an explicit
operator action.

`state=ready`, `errors=0`, and (when proxies always prefix keys)
`unmatched_keys=0` are the primary health invariants.

The strengthened stats add per-tenant current bytes/keys, lifetime peaks,
cumulative byte increases/decreases, key additions/removals, coalesced memory
change events, and accounting errors. This intentionally does not add QPS,
command, or byte-throughput tracking: those would either duplicate proxy
telemetry or introduce much larger cardinality and hot-path state.

The scrape API is versioned and pagination-safe. A random process
`stats_epoch`, registry generation/hash, and per-tenant generation make process
and tenant counter resets explicit. Prefixes are emitted as canonical
unpadded-base64url strings. The documented Datadog tag is only
`tenant_prefix_b64`; epoch and generation values are validation metadata, not
tags. RESP2 and RESP3 wire shapes have golden fixtures, and
`metrics-schema.json` is the machine-readable metric contract.

## Accuracy boundary

Reported bytes are a per-key sampled allocation estimate, not process RSS.
They intentionally do not assign global allocator fragmentation, replication
and client buffers, AOF/RDB buffers, module-global memory, or other shared
server allocations to tenants. Container payloads use the same five-sample
estimation model as `MEMORY USAGE`; key counts are exact.

Hash fields that are logically expired but not yet physically reclaimed remain
in the allocation estimate until reclamation. This prevents memory from
apparently disappearing without a corresponding allocation change. Read-driven
completion of internal hash-table rehashing is accounted for.

No per-key ledger is retained. The validation below repeatedly reconciled
module counters against `SCAN` plus `MEMORY USAGE`, including randomized
heterogeneous values and representation changes, without observed drift.

## Performance

The final benchmark pinned the server to CPU 2 and eight client threads to CPUs
4-11, with 128 clients, pipeline depth 16, 64 active tenants selected with a
Zipf 1.1 distribution, 128-byte payloads, two-second warmup, five-second
measurement, and five order-balanced repetitions. The host CPU governor was
`powersave`, so medians and deltas are more useful than absolute latency.

Conditions:

- `unpatched`: exact base commit `4669926ec`;
- `unloaded`: patched Valkey with no tenant module;
- `64`: patched Valkey plus module and 64 registered prefixes;
- `1024`: the same 64 active tenants inside a 1,024-prefix registry.

| Workload | Unpatched RPS | Unloaded RPS (core delta) | 64 RPS (module delta) | 1024 RPS (module delta) |
|---|---:|---:|---:|---:|
| overwrite-heavy SET | 2,035,541 | 2,060,946 (+1.25%) | 1,908,451 (-7.40%) | 1,858,560 (-9.82%) |
| alternating SET/DEL churn | 2,853,783 | 2,870,459 (+0.58%) | 2,460,663 (-14.28%) | 2,469,152 (-13.98%) |
| mixed reads/writes/TTL | 1,910,046 | 1,889,706 (-1.06%) | 1,747,480 (-7.53%) | 1,745,856 (-7.61%) |
| hash/zset/list collections | 1,598,048 | 1,563,479 (-2.16%) | 1,450,561 (-7.22%) | 1,468,928 (-6.05%) |

Module deltas are relative to the patched, unloaded build. Patched-unloaded
results range from -2.16% to +1.25% and do not show a consistent regression
direction on this host. The enabled cost is workload-dependent: about 6-10%
for realistic mixed/collection/overwrite profiles and 14% for deliberately
pathological create/delete churn where every operation emits an event.

The similar 64- and 1,024-prefix results confirm that prefix matching is not
linear in registry size. Every large-registry run also verified `state=ready`,
`errors=0`, total key count equal to `DBSIZE`, and exact `SCAN` plus `MEMORY
USAGE` reconciliation for the first and last five active tenants.

Sampling profiles guided two implemented optimizations:

- database 0 counters were moved out of the sparse map, eliminating map
  insert/remove churn;
- sorted prefix lookup was replaced with a byte trie.

In the same churn profile, sampled cycles attributed to the module shared
object fell from 6.28% to 5.09% (19% relative), and one supporting throughput
sample improved from 1.888M to 2.073M requests/second. Those single-run figures
are directional; the order-balanced table above is the release measurement.
A final 999 Hz churn profile attributed 4.04% of cycles to the module shared
object (3.53% callback and 0.51% counter application), versus 8.31% to generic
server-event dispatch. Key tracking was 1.05% and the optimized string sizing
symbol 0.31%. The dominant remaining target is therefore generic event-context
creation/dispatch, rather than Rust counter mutation or registry lookup.

Raw final results are in
`benchmarks/results-2026-08-15-final.json`; the benchmark generator and workload
definitions are in `benchmarks/multitenant.py`.

### Incremental cost of strengthened stats

The activity counters add no keyspace scans, per-key records, strings, or maps
to the write path. Each tenant gains eight fixed-width counters plus a
generation, and RESP maps/base64 strings are built only when a reporting
command runs.

An additional paired benchmark compared this implementation directly with
module commit `92d528a` on the same final server. Each current/prior pair ran
adjacently, direction was balanced, and each workload had eight repetitions
using the same 64-tenant Zipf workload, 128 clients, pipeline 16, five-second
measurement, and two-second warmup.

| Workload | Prior module RPS | Strengthened module RPS | Incremental change |
|---|---:|---:|---:|
| overwrite-heavy SET | 1,874,115 | 1,863,699 | -0.56% |
| alternating SET/DEL churn | 2,419,916 | 2,447,246 | +1.13% |
| mixed reads/writes/TTL | 1,741,328 | 1,743,336 | +0.12% |
| hash/zset/list collections | 1,449,055 | 1,437,120 | -0.82% |

This meets the predefined incremental budget: no more than one percentage
point for normal workloads and two points for churn. The larger 64/1,024-prefix
matrix continued to show that registry size is not a linear factor, but its
cross-condition incremental medians were noisy and contradictory on this
`powersave` host. The adjacent A/B result above is the appropriate measurement
for the added stats cost. Raw data is in
`benchmarks/results-2026-08-16-stats-paired.json`; the broader diagnostic run is
in `benchmarks/results-2026-08-16-stats.json`.

## Validation

Completed checks:

- clean server build;
- generic KeyMemoryDelta Tcl tests, including transaction/script/function
  coalescing, stream consumer groups, `MOVE`, RDB/AOF loading, and rehash
  completed by reads: 8/8;
- existing module hook regression tests: 29/29;
- Rust unit and property tests: 13/13, including saturation, tenant generation,
  load suppression, flush semantics, and error accounting;
- standalone end-to-end suite covering binary prefixes, every core collection,
  hash-field and key expiry, rename, database move/swap/flush, pagination,
  safe reconfiguration, `INFO`, `STATS`, RESP2/RESP3 `SCRAPE`, registry-change
  detection, exact activity deltas, RDB, AOF, and nonempty-load rejection;
- deterministic 10,000-operation, 16-tenant mixed-type drift stress test;
- full Valkey module API suite: 703 passed, 0 failed;
- full Valkey general integration suite: 5,342 passed, 0 failed across all 170
  test groups;
- full low-level suite: 604 passed, 2 intentionally skipped, and one unrelated
  host-specific `UtilTest.TestReclaimFilePageCache` failure (the kernel retained
  file cache after the test's reclaim request);
- 244 order-balanced performance runs across the original, broad stats, and
  paired incremental matrices, with reporting reconciliation.

## Recommendation and next steps

Proceed with a production canary. The approach is viable for real-time tenant
key-memory estimates and is materially simpler operationally than side-loading
RDB snapshots. Budget roughly 8% write-path capacity for representative mixed
traffic, and test the actual command/value-size distribution before setting a
capacity target. Churn-heavy tenants may approach the measured 14% case.

Before requesting upstream inclusion:

1. split or present the core change as a generic module observability API, with
   no tenant-specific behavior;
2. discuss sampled-allocation semantics and physical hash-field reclamation
   explicitly with Valkey maintainers;
3. add the event to official `valkeymodule-rs` bindings and remove the local
   numeric event/FFI definitions;
4. rerun on production-class hardware with the performance governor and turbo
   policy fixed, plus representative persistence and replication settings;
5. canary with periodic low-rate `SCAN` reconciliation as a monitor, not as the
   primary accounting path.

For production telemetry, implement a small Datadog Agent check or OpenMetrics
adapter against the documented `TENANTMEM.SCRAPE` contract. It should buffer a
complete pagination cycle, verify epoch/generation/hash on every page, suppress
tenant samples while state is not ready, and submit `_total` fields as
monotonic counters. This collector is deliberately outside the current scope;
no proxy changes are required.

Pub/Sub uses a similarly conservative collector-side extension without
changing this module. It is enabled by default, runs every 60 seconds, and has
an explicit `collect_pubsub: false` opt-out. `PUBSUB CHANNELS`/`SHARDCHANNELS`
expose active channel names, and batched `NUMSUB`/`SHARDNUMSUB` calls expose
subscriber counts, so a collector can group those snapshots with the same
prefix trie and publish per-tenant active-channel/subscription gauges. A cheap
`INFO stats` preflight skips either kind above the default 10,000-channel guard.
This keeps the unavoidable `O(active channels)` channel walk on Valkey's main
command thread bounded while leaving tenant-memory scraping unaffected.

An indicative loopback sweep on the benchmark host measured regular Pub/Sub
introspection as follows. `NUMSUB` used 1,000-channel batches, so its total is
spread across short commands; `CHANNELS` is one non-pageable command.

| Active channels | `CHANNELS` | Batched `NUMSUB` total | Reply data |
|---:|---:|---:|---:|
| 1,000 | 0.44 ms | 0.88 ms | 43 KiB |
| 10,000 | 4.11 ms | 9.30 ms | 430 KiB |
| 100,000 | 45.34 ms | 105.72 ms | 4.3 MiB |

This is a cardinality sweep rather than a production latency benchmark, but it
supports default-on collection for the expected small channel sets and the
preflight guard for pathological cases. Sharded channels require an equivalent
additional walk when present.

The collection contract includes node-local observed and unmatched gauges plus
success, duration, skipped, and error telemetry. Pattern subscriptions have
only the global `NUMPAT` count, so they cannot be attributed safely;
publish QPS/bytes would require hot-path instrumentation and remains out of
scope. The exact defaults, sequence, and Datadog/OpenMetrics names are in
`METRICS.md` and `metrics-schema.json`.

Possible later optimizations are configurable sampling depth, richer core
allocation-delta instrumentation, and a compressed radix trie. None is required
for the current design; the first two need an accuracy/API decision and the
third is unlikely to matter given the 64-versus-1,024 results.
