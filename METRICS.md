# Metrics collection contract

`TENANTMEM.SCRAPE` is a versioned, paginated source for Datadog custom checks
and OpenMetrics adapters. It performs no keyspace scan: reporting walks only the
configured tenant registry and allocates response objects on the scrape path.
The write path maintains fixed-width counters in each tenant record.

## Collection sequence

1. Execute `TENANTMEM.SCRAPE 0 COUNT <page-size>`; 100 to 500 is a practical
   starting point.
2. Save `schema_version`, `stats_epoch`, `generation`, and `registry_hash` from
   the first page.
3. Fetch each nonzero `next_cursor` with `GENERATION <generation>`.
4. Reject the sample and restart from cursor 0 if the command returns `ERR
   registry generation changed` or any saved metadata differs.
5. Buffer all pages. Publish tenant metrics only when `state=ready`. Always
   publish the derived global `healthy` gauge and global error/unmatched
   metrics, including while loading or degraded.
6. Use `stats_epoch` plus `tenant_generation` to identify a counter lifetime.
   Treat a changed identity as a reset, never as a negative rate.

Do not use `stats_epoch`, `generation`, `registry_hash`, or
`tenant_generation` as metric tags. That would create unbounded time-series
cardinality. The only module-defined tenant tag is
`tenant_prefix_b64:<canonical-unpadded-base64url-prefix>`.

RESP2 encodes maps as flat alternating field/value arrays; RESP3 uses native
maps. The golden wire-shape contracts are
[`scrape-resp2.json`](tests/fixtures/scrape-resp2.json) and
[`scrape-resp3.json`](tests/fixtures/scrape-resp3.json).

## Global metrics

| Source field | Type | Datadog name | OpenMetrics name |
|---|---|---|---|
| `state` (`ready` = 1) | gauge | `valkey.tenant_memory.healthy` | `valkey_tenant_memory_healthy` |
| `tenant_count` | gauge | `valkey.tenant_memory.tenant_count` | `valkey_tenant_memory_tenant_count` |
| `total_bytes` | gauge | `valkey.tenant_memory.total_bytes` | `valkey_tenant_memory_total_bytes` |
| `total_keys` | gauge | `valkey.tenant_memory.total_keys` | `valkey_tenant_memory_total_keys` |
| `unmatched_bytes` | gauge | `valkey.tenant_memory.unmatched_bytes` | `valkey_tenant_memory_unmatched_bytes` |
| `unmatched_keys` | gauge | `valkey.tenant_memory.unmatched_keys` | `valkey_tenant_memory_unmatched_keys` |
| `events_total` | counter | `valkey.tenant_memory.events_total` | `valkey_tenant_memory_events_total` |
| `errors_total` | counter | `valkey.tenant_memory.errors_total` | `valkey_tenant_memory_errors_total` |
| `discarded_drift_bytes_total` | counter | `valkey.tenant_memory.discarded_drift_bytes_total` | `valkey_tenant_memory_discarded_drift_bytes_total` |

`events_total` counts all received key-memory delta callbacks, including load
rebuilds. It is a health/volume diagnostic. The per-tenant
`memory_change_events_total` below intentionally counts only live activity.

## Per-tenant metrics

Every row has the `tenant_prefix_b64` tag derived from `prefix_b64`.

| Source field | Type | Datadog name | OpenMetrics name |
|---|---|---|---|
| `bytes` | gauge | `valkey.tenant_memory.bytes` | `valkey_tenant_memory_bytes` |
| `keys` | gauge | `valkey.tenant_memory.keys` | `valkey_tenant_memory_keys` |
| `peak_bytes` | gauge | `valkey.tenant_memory.peak_bytes` | `valkey_tenant_memory_peak_bytes` |
| `peak_keys` | gauge | `valkey.tenant_memory.peak_keys` | `valkey_tenant_memory_peak_keys` |
| `memory_increase_bytes_total` | counter | `valkey.tenant_memory.memory_increase_bytes_total` | `valkey_tenant_memory_memory_increase_bytes_total` |
| `memory_decrease_bytes_total` | counter | `valkey.tenant_memory.memory_decrease_bytes_total` | `valkey_tenant_memory_memory_decrease_bytes_total` |
| `key_count_increase_total` | counter | `valkey.tenant_memory.key_count_increase_total` | `valkey_tenant_memory_key_count_increase_total` |
| `key_count_decrease_total` | counter | `valkey.tenant_memory.key_count_decrease_total` | `valkey_tenant_memory_key_count_decrease_total` |
| `memory_change_events_total` | counter | `valkey.tenant_memory.memory_change_events_total` | `valkey_tenant_memory_memory_change_events_total` |
| `accounting_errors_total` | counter | `valkey.tenant_memory.accounting_errors_total` | `valkey_tenant_memory_accounting_errors_total` |

For a Datadog Agent custom check, submit gauges with `gauge()` and counters with
`monotonic_count()`. For an OpenMetrics adapter, expose counters with the
`_total` suffix exactly as listed. The machine-readable source of truth is
[`metrics-schema.json`](metrics-schema.json); integration tests verify that its
sources and naming rules match the live RESP2 and RESP3 contracts.

Datadog references:

- [Custom Agent check metric submission](https://docs.datadoghq.com/metrics/custom_metrics/agent_metrics_submission/)
- [OpenMetrics integration](https://docs.datadoghq.com/integrations/openmetrics/)
- [Built-in Redis check source](https://github.com/DataDog/integrations-core/blob/master/redisdb/datadog_checks/redisdb/redisdb.py)

## Optional Pub/Sub view

Pub/Sub is deliberately not part of the module's mutation-path accounting.
Channels are not keys, are not persisted, and are not scoped by database. A
useful per-tenant snapshot can instead be derived by the metrics collector at a
lower cadence:

1. Read `PUBSUB CHANNELS` and `PUBSUB SHARDCHANNELS` once per backend.
2. Classify each returned channel with the same prefix registry.
3. Batch those names through `PUBSUB NUMSUB` and `PUBSUB SHARDNUMSUB`.
4. Emit per-tenant gauges for active channel count and summed subscriptions,
   using the existing `tenant_prefix_b64` tag. Suggested names are
   `valkey.tenant_memory.pubsub.active_channels`,
   `valkey.tenant_memory.pubsub.subscriptions`, and corresponding
   `.shard_active_channels`/`.shard_subscriptions` names.

This is scrape-time `O(active channels)`, not a constant-time metric. It should
remain opt-in, run less frequently than the memory scrape when channel counts
are large, and execute on every relevant node because Pub/Sub introspection is
node-local in a cluster. Pattern subscriptions cannot be assigned to tenants
from Valkey's current introspection API: `PUBSUB NUMPAT` returns only one global
unique-pattern count. Publish QPS and payload bytes would require command-path
instrumentation and remain intentionally out of scope.

Valkey references:

- [Pub/Sub semantics and scoping](https://valkey.io/topics/pubsub/)
- [`PUBSUB CHANNELS`](https://valkey.io/commands/pubsub-channels/)
- [`PUBSUB NUMSUB`](https://valkey.io/commands/pubsub-numsub/)
- [`PUBSUB SHARDCHANNELS`](https://valkey.io/commands/pubsub-shardchannels/)
- [`PUBSUB SHARDNUMSUB`](https://valkey.io/commands/pubsub-shardnumsub/)
- [`PUBSUB NUMPAT`](https://valkey.io/commands/pubsub-numpat/)
