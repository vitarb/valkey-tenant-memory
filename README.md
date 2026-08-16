# Valkey tenant memory

`valkey-tenant-memory` is a standalone Valkey module that maintains real-time,
per-prefix key-memory estimates for a shared, prefix-partitioned keyspace. It
does not scan the keyspace on the request path or retain per-key state.

The module requires the small `KeyMemoryDelta` server-event extension in
[`vitarb/valkey` commit `ad0eb5abe`](https://github.com/vitarb/valkey/commit/ad0eb5abe)
on branch `agent/tenant-memory-delta`. The extension reports a key's old and new
sampled allocation once per execution unit. The module maps that delta to a
tenant with a compact byte trie and updates in-memory counters.

## Build

```sh
cargo build --release
```

The loadable artifact is
`target/release/libvalkey_tenant_memory.so`.

## Configure and load

`tenantmem.prefixes` is a comma-separated list of canonical, unpadded base64url
values. Encoding makes arbitrary binary prefixes unambiguous in Valkey
configuration files. Prefixes must be non-empty, unique, and prefix-free.

For prefixes `tenant-a:` and `tenant-b:`:

```sh
python - <<'PY'
import base64
print(",".join(base64.urlsafe_b64encode(p).rstrip(b"=").decode()
               for p in (b"tenant-a:", b"tenant-b:")))
PY
```

Load the module before any data:

```text
loadmodule /opt/valkey/libvalkey_tenant_memory.so
tenantmem.prefixes dGVuYW50LWE6,dGVuYW50LWI6
```

The equivalent command-line form is:

```sh
valkey-server \
  --loadmodule /opt/valkey/libvalkey_tenant_memory.so \
  --tenantmem.prefixes dGVuYW50LWE6,dGVuYW50LWI6
```

The module refuses dynamic loading into a nonempty server because it cannot
construct an accurate baseline without a scan. `CONFIG SET
tenantmem.prefixes ...` is supported with two safety rules:

- a prefix with live tracked keys cannot be removed;
- a prefix cannot be added while unmatched tracked keys exist, because old
  unmatched keys might belong to it.

## Reporting API

All reporting commands are read-only. `DB ALL` is the default.

```text
TENANTMEM.USAGE <raw-prefix> [DB <dbid>|ALL]
  => bytes <n> keys <n> state ready|loading|degraded

TENANTMEM.UNMATCHED [DB <dbid>|ALL]
  => bytes <n> keys <n> state ready|loading|degraded

TENANTMEM.LIST <cursor> [COUNT 1..1000] [DB <dbid>|ALL]
  => <next-cursor> [[<raw-prefix>, <bytes>, <keys>], ...]

TENANTMEM.STATUS
  => state, generation, registry_hash, tenants, bytes, keys,
     unmatched_bytes, unmatched_keys, events, errors,
     discarded_drift_bytes
```

`INFO tenantmem_tenant_memory` exposes fleet-friendly aggregate fields. The
commands belong to the custom ACL category `@tenant-memory`.

Operationally, alert on any of the following:

- `state` is not `ready`;
- `errors` is nonzero;
- `unmatched_keys` is nonzero when every proxy request should be prefixed.

## Semantics and lifecycle

`bytes` is the sum of the same five-sample allocation estimate used by the
server's `MEMORY USAGE` machinery. It includes key/value allocations and
container estimates; it is not a division of process RSS. Global allocator
fragmentation, replication buffers, client buffers, module-global memory, and
other non-key allocations are therefore not assigned to tenants.

Repeated mutations of one key in a transaction, Lua script, function, or other
execution unit produce one final delta. `FLUSHDB`, `FLUSHALL`, `SWAPDB`, key
expiry, hash-field expiry, eviction, `MOVE`, rename, RDB loading, AOF replay,
and asynchronous replication loads are handled. During loading the state is
`loading`; failed accounting or loading transitions the state to `degraded`.

Counters are deliberately not persisted separately. RDB and AOF recovery
rebuild them from the keys loaded by Valkey, avoiding a second durable state
that could diverge from the keyspace.

## Validate

Against a patched Valkey build:

```sh
cargo test
cargo build --release
python tests/integration.py \
  --server /path/to/valkey/src/valkey-server \
  --module target/release/libvalkey_tenant_memory.so
python tests/stress.py \
  --server /path/to/valkey/src/valkey-server \
  --module target/release/libvalkey_tenant_memory.so
```

The reproducible multitenant benchmark and its options are documented by:

```sh
python benchmarks/multitenant.py --help
```

See [REPORT.md](REPORT.md) for the evaluated design, validation matrix,
performance results, and remaining upstream work.
