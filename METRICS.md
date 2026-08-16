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

## Default Pub/Sub view

Pub/Sub is deliberately not part of the module's mutation-path accounting.
Channels are not keys, are not persisted, and are not scoped by database. A
useful per-tenant snapshot is instead derived by the metrics collector.
Collectors implementing this contract enable Pub/Sub collection by default and
allow it to be disabled explicitly:

```yaml
collect_pubsub: true
pubsub_interval_seconds: 60
pubsub_numsub_batch_size: 1000
pubsub_max_channels_per_kind: 10000
```

Setting `collect_pubsub: false` is the opt-out. It must suppress all Pub/Sub
commands without affecting `TENANTMEM.SCRAPE` or the tenant-memory metrics. A
collector should always expose `collection_enabled`, including when disabled;
when disabled, it should omit the other Pub/Sub series.

An enabled collection cycle is:

1. Obtain a complete, internally consistent `TENANTMEM.SCRAPE` and decode its
   configured `prefix_b64` values for channel classification.
2. Read `INFO stats`. Always publish its `pubsub_channels` and
   `pubsubshard_channels` values as the observed channel gauges.
3. Independently skip the regular or sharded walk when its observed count is
   greater than `pubsub_max_channels_per_kind`. Increment
   `collection_skipped_total`, set `collection_success` to zero, and omit only
   the affected tenant gauges rather than publishing misleading zeroes.
4. Read `PUBSUB CHANNELS` and `PUBSUB SHARDCHANNELS` for the kinds that passed
   the guard.
5. Classify each returned channel with the tenant prefix registry and batch
   the names through `PUBSUB NUMSUB` or `PUBSUB SHARDNUMSUB`.
6. Verify that the module registry generation is unchanged. Discard the
   Pub/Sub sample and count an error if it changed during collection.
7. Emit active-channel and summed-subscription gauges for every configured
   tenant, including zeroes, plus unmatched gauges for names that violate the
   prefix policy.

The four tenant gauges have the existing `tenant_prefix_b64` tag:

| Value | Datadog name | OpenMetrics name |
|---|---|---|
| regular active channels | `valkey.tenant_memory.pubsub.active_channels` | `valkey_tenant_memory_pubsub_active_channels` |
| regular subscriptions | `valkey.tenant_memory.pubsub.subscriptions` | `valkey_tenant_memory_pubsub_subscriptions` |
| sharded active channels | `valkey.tenant_memory.pubsub.shard_active_channels` | `valkey_tenant_memory_pubsub_shard_active_channels` |
| sharded subscriptions | `valkey.tenant_memory.pubsub.shard_subscriptions` | `valkey_tenant_memory_pubsub_shard_subscriptions` |

Collector health and node-local policy gauges have no tenant tag:

| Value | Type | Datadog name | OpenMetrics name |
|---|---|---|---|
| enabled | gauge | `valkey.tenant_memory.pubsub.collection_enabled` | `valkey_tenant_memory_pubsub_collection_enabled` |
| last cycle successful | gauge | `valkey.tenant_memory.pubsub.collection_success` | `valkey_tenant_memory_pubsub_collection_success` |
| last cycle duration | gauge | `valkey.tenant_memory.pubsub.collection_duration_seconds` | `valkey_tenant_memory_pubsub_collection_duration_seconds` |
| guarded kinds skipped | counter | `valkey.tenant_memory.pubsub.collection_skipped_total` | `valkey_tenant_memory_pubsub_collection_skipped_total` |
| collection errors | counter | `valkey.tenant_memory.pubsub.collection_errors_total` | `valkey_tenant_memory_pubsub_collection_errors_total` |
| observed regular channels | gauge | `valkey.tenant_memory.pubsub.observed_active_channels` | `valkey_tenant_memory_pubsub_observed_active_channels` |
| observed sharded channels | gauge | `valkey.tenant_memory.pubsub.observed_shard_active_channels` | `valkey_tenant_memory_pubsub_observed_shard_active_channels` |
| unmatched regular channels | gauge | `valkey.tenant_memory.pubsub.unmatched_active_channels` | `valkey_tenant_memory_pubsub_unmatched_active_channels` |
| unmatched regular subscriptions | gauge | `valkey.tenant_memory.pubsub.unmatched_subscriptions` | `valkey_tenant_memory_pubsub_unmatched_subscriptions` |
| unmatched sharded channels | gauge | `valkey.tenant_memory.pubsub.unmatched_shard_active_channels` | `valkey_tenant_memory_pubsub_unmatched_shard_active_channels` |
| unmatched sharded subscriptions | gauge | `valkey.tenant_memory.pubsub.unmatched_shard_subscriptions` | `valkey_tenant_memory_pubsub_unmatched_shard_subscriptions` |

`PUBSUB CHANNELS` and `PUBSUB SHARDCHANNELS` are `O(active channels)` and execute
on Valkey's main command thread. Prefix matching, aggregation, and metric
submission run in the collector process. The 60-second cadence and 10,000
channel-per-kind guard are therefore part of the default contract. `NUMSUB`
requests are bounded by the configured batch size, but the channel-list commands
cannot be paginated.

Collection must execute on every relevant node because Pub/Sub introspection is
node-local in a cluster. Active-channel gauges represent node/channel
memberships and must not be summed as a cluster-wide unique-channel count. Do
not add channel names, registry generations, or epochs as tags. Pattern
subscriptions cannot be assigned to tenants from Valkey's current introspection
API: `PUBSUB NUMPAT` returns only one global unique-pattern count. Publish QPS
and payload bytes would require command-path instrumentation and remain
intentionally out of scope.

Valkey references:

- [Pub/Sub semantics and scoping](https://valkey.io/topics/pubsub/)
- [`PUBSUB CHANNELS`](https://valkey.io/commands/pubsub-channels/)
- [`PUBSUB NUMSUB`](https://valkey.io/commands/pubsub-numsub/)
- [`PUBSUB SHARDCHANNELS`](https://valkey.io/commands/pubsub-shardchannels/)
- [`PUBSUB SHARDNUMSUB`](https://valkey.io/commands/pubsub-shardnumsub/)
- [`PUBSUB NUMPAT`](https://valkey.io/commands/pubsub-numpat/)
