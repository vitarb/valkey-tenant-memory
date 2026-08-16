#!/usr/bin/env python3
"""End-to-end validation against a Valkey server with KeyMemoryDelta support."""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Iterable


class ResponseError(RuntimeError):
    pass


class Client:
    def __init__(self, port: int, protocol: int = 2):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.file = self.socket.makefile("rb")
        if protocol == 3:
            hello = self.command("HELLO", 3)
            assert isinstance(hello, dict), hello

    def close(self) -> None:
        self.file.close()
        self.socket.close()

    def command(self, *parts: str | bytes | int):
        encoded = [str(part).encode() if isinstance(part, int) else part.encode() if isinstance(part, str) else part for part in parts]
        request = [f"*{len(encoded)}\r\n".encode()]
        for part in encoded:
            request.extend((f"${len(part)}\r\n".encode(), part, b"\r\n"))
        self.socket.sendall(b"".join(request))
        return self._read()

    def _line(self) -> bytes:
        line = self.file.readline()
        if not line.endswith(b"\r\n"):
            raise EOFError("server closed the connection")
        return line[:-2]

    def _read(self):
        marker = self.file.read(1)
        if marker == b"+":
            return self._line().decode()
        if marker == b"-":
            raise ResponseError(self._line().decode())
        if marker == b":":
            return int(self._line())
        if marker == b"$":
            length = int(self._line())
            if length == -1:
                return None
            value = self.file.read(length)
            if self.file.read(2) != b"\r\n":
                raise ValueError("malformed bulk string")
            return value
        if marker == b"*":
            length = int(self._line())
            if length == -1:
                return None
            return [self._read() for _ in range(length)]
        if marker == b"%":
            length = int(self._line())
            return {self._read(): self._read() for _ in range(length)}
        if marker == b"~":
            length = int(self._line())
            return [self._read() for _ in range(length)]
        if marker == b"_":
            assert self._line() == b""
            return None
        if marker == b"#":
            value = self._line()
            assert value in (b"t", b"f")
            return value == b"t"
        if marker == b",":
            return float(self._line())
        if marker == b"(":
            return int(self._line())
        raise ValueError(f"unsupported RESP marker {marker!r}")


def map_reply(reply: list | dict) -> dict[bytes, object]:
    if isinstance(reply, dict):
        return reply
    assert len(reply) % 2 == 0, reply
    return dict(zip(reply[::2], reply[1::2]))


def encode_prefixes(prefixes: Iterable[bytes]) -> str:
    return ",".join(
        base64.urlsafe_b64encode(prefix).rstrip(b"=").decode() for prefix in prefixes
    )


def free_port() -> int:
    with socket.socket() as candidate:
        candidate.bind(("127.0.0.1", 0))
        return candidate.getsockname()[1]


class Server:
    def __init__(
        self,
        executable: Path,
        module: Path,
        directory: Path,
        prefixes: list[bytes] | None = None,
        appendonly: bool = False,
        load_module: bool = True,
    ):
        self.executable = executable.resolve()
        self.module = module.resolve()
        self.directory = directory
        self.port = free_port()
        command = [
            str(self.executable),
            "--bind",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--protected-mode",
            "no",
            "--enable-debug-command",
            "yes",
            "--enable-module-command",
            "yes",
            "--dir",
            str(directory),
            "--dbfilename",
            "dump.rdb",
            "--appendonly",
            "yes" if appendonly else "no",
            "--save",
            "",
        ]
        if load_module:
            command.extend(("--loadmodule", str(self.module)))
            if prefixes is not None:
                command.extend(("--tenantmem.prefixes", encode_prefixes(prefixes)))
        self.log = (directory / f"server-{self.port}.log").open("wb")
        self.process = subprocess.Popen(command, stdout=self.log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                self.log.flush()
                raise RuntimeError((directory / f"server-{self.port}.log").read_text())
            try:
                probe = Client(self.port)
                if probe.command("PING") == "PONG":
                    probe.close()
                    break
            except (OSError, EOFError):
                time.sleep(0.02)
        else:
            self.process.kill()
            raise TimeoutError("Valkey did not become ready")

    def client(self, protocol: int = 2) -> Client:
        return Client(self.port, protocol)

    def stop(self, save: bool = False) -> None:
        if self.process.poll() is None:
            with contextlib.suppress(OSError, EOFError, ResponseError, ValueError):
                client = self.client()
                client.command("SHUTDOWN", "SAVE" if save else "NOSAVE")
                client.close()
            self.process.wait(timeout=10)
        self.log.close()


def expect_error(fragment: str, operation) -> None:
    try:
        operation()
    except ResponseError as error:
        assert fragment in str(error), error
    else:
        raise AssertionError(f"expected error containing {fragment!r}")


def validate_metric_manifest() -> None:
    project = Path(__file__).parent.parent
    manifest = json.loads((project / "metrics-schema.json").read_text())
    contract = json.loads((Path(__file__).parent / "fixtures" / "scrape-resp3.json").read_text())
    global_fields = set(contract["scrape_fields"])
    tenant_fields = set(contract["tenant_fields"])
    assert manifest["schema_version"] == contract["schema_version"]
    assert manifest["tenant_tag"] == "tenant_prefix_b64"
    assert not set(manifest["metadata_only"]) & {manifest["tenant_tag"]}
    for metric in manifest["metrics"]:
        available = global_fields if metric["scope"] == "global" else tenant_fields
        assert metric["source"] in available
        assert metric["datadog"].startswith("valkey.tenant_memory.")
        assert metric["openmetrics"].startswith("valkey_tenant_memory_")
        if metric["type"] == "counter":
            assert metric["source"].endswith("_total")
            assert metric["datadog"].endswith("_total")
            assert metric["openmetrics"].endswith("_total")

    pubsub = manifest["pubsub_collection"]
    assert pubsub["schema_version"] == 1
    assert pubsub["enabled_by_default"] is True
    assert pubsub["config"] == {
        "collect_pubsub": True,
        "pubsub_interval_seconds": 60,
        "pubsub_numsub_batch_size": 1000,
        "pubsub_max_channels_per_kind": 10000,
    }
    assert pubsub["scope"] == "node"
    assert pubsub["tenant_tag"] == manifest["tenant_tag"]
    assert pubsub["preflight"] == {
        "command": "INFO stats",
        "channel_count_field": "pubsub_channels",
        "shard_channel_count_field": "pubsubshard_channels",
    }
    required_pubsub_sources = {
        "collection_enabled",
        "collection_success",
        "collection_duration_seconds",
        "collection_skipped_total",
        "collection_errors_total",
        "observed_active_channels",
        "observed_shard_active_channels",
        "unmatched_active_channels",
        "unmatched_subscriptions",
        "unmatched_shard_active_channels",
        "unmatched_shard_subscriptions",
        "active_channels",
        "subscriptions",
        "shard_active_channels",
        "shard_subscriptions",
    }
    assert {metric["source"] for metric in pubsub["metrics"]} == required_pubsub_sources
    all_metrics = [*manifest["metrics"], *pubsub["metrics"]]
    assert len({metric["datadog"] for metric in all_metrics}) == len(all_metrics)
    assert len({metric["openmetrics"] for metric in all_metrics}) == len(all_metrics)
    for metric in pubsub["metrics"]:
        assert metric["scope"] in {"collector", "node", "tenant"}
        assert metric["datadog"].startswith("valkey.tenant_memory.pubsub.")
        assert metric["openmetrics"].startswith("valkey_tenant_memory_pubsub_")
        if metric["type"] == "counter":
            assert metric["source"].endswith("_total")
            assert metric["datadog"].endswith("_total")
            assert metric["openmetrics"].endswith("_total")


def usage(client: Client, prefix: bytes, db: int | str = "ALL") -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.USAGE", prefix, "DB", db))


def unmatched(client: Client, db: int | str = "ALL") -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.UNMATCHED", "DB", db))


def status(client: Client) -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.STATUS"))


def stats(client: Client, prefix: bytes) -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.STATS", prefix))


def scrape(
    client: Client, cursor: int, count: int | None = None, generation: int | None = None
) -> dict[bytes, object]:
    command: list[str | int] = ["TENANTMEM.SCRAPE", cursor]
    if count is not None:
        command.extend(("COUNT", count))
    if generation is not None:
        command.extend(("GENERATION", generation))
    return map_reply(client.command(*command))


def scrape_tenants(reply: dict[bytes, object]) -> list[dict[bytes, object]]:
    return [map_reply(row) for row in reply[b"tenants"]]


def scan_keys(client: Client, prefix: bytes, db: int = 0) -> list[bytes]:
    client.command("SELECT", db)
    cursor = 0
    keys: list[bytes] = []
    while True:
        cursor_reply, batch = client.command("SCAN", cursor, "MATCH", prefix + b"*", "COUNT", 1000)
        cursor = int(cursor_reply)
        keys.extend(batch)
        if cursor == 0:
            return keys


def memory_sum(client: Client, keys: Iterable[bytes], db: int = 0) -> int:
    client.command("SELECT", db)
    total = 0
    for key in keys:
        value = client.command("MEMORY", "USAGE", key)
        if value is not None:
            total += value
    return total


def assert_prefix_exact(client: Client, prefix: bytes, db: int = 0) -> None:
    keys = scan_keys(client, prefix, db)
    reported = usage(client, prefix, db)
    assert reported[b"bytes"] == memory_sum(client, keys, db), (prefix, reported, keys)
    assert reported[b"keys"] == len(keys), (prefix, reported, keys)


def exercise_live_accounting(server: Server, prefixes: list[bytes]) -> None:
    client = server.client()
    encoded = encode_prefixes(prefixes)
    assert client.command("CONFIG", "SET", "tenantmem.prefixes", encoded) == "OK"
    assert map_reply(client.command("CONFIG", "GET", "tenantmem.prefixes"))[b"tenantmem.prefixes"] == encoded.encode()

    initial_stats = stats(client, prefixes[0])
    initial_generation = initial_stats[b"generation"]
    initial_tenant_generation = initial_stats[b"tenant_generation"]
    assert initial_stats[b"schema_version"] == 1
    assert len(initial_stats[b"stats_epoch"]) == 32
    assert all(chr(byte) in "0123456789abcdef" for byte in initial_stats[b"stats_epoch"])
    assert initial_stats[b"prefix_b64"] == encode_prefixes([prefixes[0]]).encode()
    assert client.command("CONFIG", "SET", "tenantmem.prefixes", encoded) == "OK"
    assert stats(client, prefixes[0])[b"generation"] == initial_generation

    transient = b"tenant-transient:"
    expanded = [*prefixes, transient]
    assert client.command("CONFIG", "SET", "tenantmem.prefixes", encode_prefixes(expanded)) == "OK"
    expanded_generation = stats(client, transient)[b"tenant_generation"]
    assert stats(client, prefixes[0])[b"tenant_generation"] == initial_tenant_generation
    assert client.command("CONFIG", "SET", "tenantmem.prefixes", encoded) == "OK"
    assert client.command("CONFIG", "SET", "tenantmem.prefixes", encode_prefixes(expanded)) == "OK"
    assert stats(client, transient)[b"tenant_generation"] > expanded_generation
    assert client.command("CONFIG", "SET", "tenantmem.prefixes", encoded) == "OK"

    tenant_a, tenant_b, tenant_binary = prefixes
    expect_error(
        "prefix-free",
        lambda: client.command("CONFIG", "SET", "tenantmem.prefixes", encode_prefixes([b"a", b"ab"])),
    )
    assert usage(client, tenant_a)[b"keys"] == 0

    probe = tenant_a + b"activity-probe"
    before = stats(client, tenant_a)
    client.command("SET", probe, b"small")
    created_bytes = client.command("MEMORY", "USAGE", probe)
    after_create = stats(client, tenant_a)
    assert after_create[b"memory_increase_bytes_total"] - before[b"memory_increase_bytes_total"] == created_bytes
    assert after_create[b"key_count_increase_total"] - before[b"key_count_increase_total"] == 1
    assert after_create[b"memory_change_events_total"] - before[b"memory_change_events_total"] == 1
    old_bytes = created_bytes
    client.command("APPEND", probe, b"x" * 4096)
    new_bytes = client.command("MEMORY", "USAGE", probe)
    after_grow = stats(client, tenant_a)
    assert after_grow[b"memory_increase_bytes_total"] - after_create[b"memory_increase_bytes_total"] == new_bytes - old_bytes
    assert after_grow[b"peak_bytes"] >= after_grow[b"bytes"]
    assert after_grow[b"peak_keys"] >= after_grow[b"keys"]
    client.command("DEL", probe)
    after_delete = stats(client, tenant_a)
    assert after_delete[b"memory_decrease_bytes_total"] - after_grow[b"memory_decrease_bytes_total"] == new_bytes
    assert after_delete[b"key_count_decrease_total"] - after_grow[b"key_count_decrease_total"] == 1
    assert after_delete[b"memory_change_events_total"] - after_grow[b"memory_change_events_total"] == 1

    client.command("SET", tenant_a + b"string", b"value")
    client.command("APPEND", tenant_a + b"string", b"-more")
    client.command("HSET", tenant_a + b"hash", "one", "1", "two", "2")
    client.command("HSET", tenant_a + b"hash", "three", "3")
    client.command("HGETEX", tenant_a + b"hash", "PX", 60000, "FIELDS", 1, "one")
    client.command("HPERSIST", tenant_a + b"hash", "FIELDS", 1, "one")
    expiring_hash = tenant_a + b"hash-expiry"
    client.command("HSET", expiring_hash, "persistent", "1", "expiring", "2")
    client.command("HPEXPIRE", expiring_hash, 20, "FIELDS", 1, "expiring")
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and client.command("HEXISTS", expiring_hash, "expiring"):
        time.sleep(0.01)
    assert client.command("HEXISTS", expiring_hash, "expiring") == 0
    client.command("LPUSH", tenant_a + b"list", "a", "b", "c")
    client.command("LPOP", tenant_a + b"list")
    client.command("SADD", tenant_a + b"set", "a", "b", "c")
    client.command("SREM", tenant_a + b"set", "b")
    client.command("ZADD", tenant_a + b"zset", 1, "a", 2, "b")
    client.command("ZREM", tenant_a + b"zset", "a")
    assert_prefix_exact(client, tenant_a)

    events_before = status(client)[b"events"]
    tenant_events_before = stats(client, tenant_a)[b"memory_change_events_total"]
    assert client.command("MULTI") == "OK"
    assert client.command("SET", tenant_a + b"transaction", "one") == "QUEUED"
    assert client.command("APPEND", tenant_a + b"transaction", "two") == "QUEUED"
    assert client.command("APPEND", tenant_a + b"transaction", "three") == "QUEUED"
    client.command("EXEC")
    assert status(client)[b"events"] - events_before == 1
    assert stats(client, tenant_a)[b"memory_change_events_total"] - tenant_events_before == 1

    events_before = status(client)[b"events"]
    client.command(
        "EVAL",
        "redis.call('HSET', KEYS[1], 'one', '1'); redis.call('HSET', KEYS[1], 'two', '2')",
        1,
        tenant_a + b"script",
    )
    assert status(client)[b"events"] - events_before == 1

    client.command(
        "FUNCTION",
        "LOAD",
        "#!lua name=tenantmem_integration\n"
        "server.register_function('tenantmem_write', function(KEYS, ARGV) "
        "redis.call('SET', KEYS[1], ARGV[1]); "
        "redis.call('APPEND', KEYS[1], ARGV[2]); return 1 end)",
    )
    events_before = status(client)[b"events"]
    client.command("FCALL", "tenantmem_write", 1, tenant_a + b"function", "first", "second")
    assert status(client)[b"events"] - events_before == 1
    client.command("FUNCTION", "DELETE", "tenantmem_integration")

    stream = tenant_a + b"stream"
    client.command("XGROUP", "CREATE", stream, "group", 0, "MKSTREAM")
    entry_id = client.command("XADD", stream, "*", "field", "value")
    client.command("XREADGROUP", "GROUP", "group", "consumer", "COUNT", 1, "STREAMS", stream, ">")
    assert_prefix_exact(client, tenant_a)
    assert client.command("XACK", stream, "group", entry_id) == 1
    assert_prefix_exact(client, tenant_a)

    client.command("SET", tenant_b + b"key", "value")
    client.command("SET", tenant_binary + b"key", b"\x00\xffvalue")
    client.command("SET", "unprefixed", "value")
    assert usage(client, tenant_b)[b"keys"] == 1
    assert usage(client, tenant_binary)[b"keys"] == 1
    assert unmatched(client)[b"keys"] == 1
    assert unmatched(client)[b"bytes"] == client.command("MEMORY", "USAGE", "unprefixed")
    expect_error(
        "unmatched tracked key count is zero",
        lambda: client.command(
            "CONFIG",
            "SET",
            "tenantmem.prefixes",
            encode_prefixes([*prefixes, b"new-tenant:"]),
        ),
    )
    configured = map_reply(client.command("CONFIG", "GET", "tenantmem.prefixes"))
    assert configured[b"tenantmem.prefixes"] == encoded.encode(), configured

    client.command("SET", tenant_a + b"rename", "payload")
    a_before = usage(client, tenant_a)[b"keys"]
    b_before = usage(client, tenant_b)[b"keys"]
    client.command("RENAME", tenant_a + b"rename", tenant_b + b"rename")
    assert usage(client, tenant_a)[b"keys"] == a_before - 1
    assert usage(client, tenant_b)[b"keys"] == b_before + 1

    client.command("SELECT", 2)
    client.command("SET", tenant_a + b"dbkey", "database")
    assert usage(client, tenant_a, 2)[b"keys"] == 1
    assert client.command("MOVE", tenant_a + b"dbkey", 3) == 1
    assert usage(client, tenant_a, 2)[b"keys"] == 0
    assert usage(client, tenant_a, 3)[b"keys"] == 1
    client.command("SWAPDB", 2, 3)
    assert usage(client, tenant_a, 2)[b"keys"] == 1
    assert usage(client, tenant_a, 3)[b"keys"] == 0
    flush_before = stats(client, tenant_a)
    removed = usage(client, tenant_a, 2)
    client.command("SELECT", 2)
    client.command("FLUSHDB")
    assert usage(client, tenant_a, 2)[b"keys"] == 0
    flush_after = stats(client, tenant_a)
    assert flush_after[b"memory_decrease_bytes_total"] - flush_before[b"memory_decrease_bytes_total"] == removed[b"bytes"]
    assert flush_after[b"key_count_decrease_total"] - flush_before[b"key_count_decrease_total"] == removed[b"keys"]
    assert flush_after[b"memory_change_events_total"] == flush_before[b"memory_change_events_total"]
    client.command("SELECT", 0)

    client.command("SET", tenant_a + b"expires", "value", "PX", 20)
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and client.command("EXISTS", tenant_a + b"expires"):
        time.sleep(0.01)
    assert client.command("EXISTS", tenant_a + b"expires") == 0
    assert_prefix_exact(client, tenant_a)

    rows = client.command("TENANTMEM.LIST", 0, "COUNT", 2)
    assert rows[0] == 2
    assert len(rows[1]) == 2
    final_rows = client.command("TENANTMEM.LIST", rows[0], "COUNT", 2)
    assert final_rows[0] == 0
    assert len(final_rows[1]) == 1

    resp2_contract = json.loads(
        (Path(__file__).parent / "fixtures" / "scrape-resp2.json").read_text()
    )
    raw_page = client.command("TENANTMEM.SCRAPE", 0, "COUNT", 2)
    assert isinstance(raw_page, list)
    page = map_reply(raw_page)
    assert sorted(key.decode() for key in page) == resp2_contract["scrape_fields"]
    assert page[b"schema_version"] == resp2_contract["schema_version"]
    assert page[b"next_cursor"] == 2
    assert page[b"tenant_count"] == 3
    assert all(isinstance(row, list) for row in page[b"tenants"])
    assert len(scrape_tenants(page)) == 2
    for tenant in scrape_tenants(page):
        assert sorted(key.decode() for key in tenant) == resp2_contract["tenant_fields"]
    final_page = scrape(client, page[b"next_cursor"], count=2, generation=page[b"generation"])
    assert final_page[b"next_cursor"] == 0
    assert len(scrape_tenants(final_page)) == 1
    assert final_page[b"stats_epoch"] == page[b"stats_epoch"]
    assert final_page[b"registry_hash"] == page[b"registry_hash"]
    expect_error(
        "registry generation changed",
        lambda: scrape(client, 0, generation=page[b"generation"] + 1),
    )
    expect_error("COUNT must be between 1 and 1000", lambda: scrape(client, 0, count=0))
    expect_error("invalid cursor", lambda: scrape(client, 1000))

    resp3 = server.client(protocol=3)
    resp3_page = scrape(resp3, 0, count=2)
    resp3_contract = json.loads(
        (Path(__file__).parent / "fixtures" / "scrape-resp3.json").read_text()
    )
    assert isinstance(resp3_page, dict)
    assert sorted(key.decode() for key in resp3_page) == resp3_contract["scrape_fields"]
    assert len(scrape_tenants(resp3_page)) == 2
    assert all(isinstance(row, dict) for row in resp3_page[b"tenants"])
    for tenant in scrape_tenants(resp3_page):
        assert sorted(key.decode() for key in tenant) == resp3_contract["tenant_fields"]
    resp3.close()

    expect_error(
        "tracked key count reaches zero",
        lambda: client.command("CONFIG", "SET", "tenantmem.prefixes", encode_prefixes([tenant_b, tenant_binary])),
    )
    current_status = status(client)
    assert current_status[b"state"] == "ready", current_status
    assert current_status[b"errors"] == 0, current_status
    assert current_status[b"tenants"] == 3
    assert client.command("INFO", "tenantmem_tenant_memory").find(b"tenantmem_state:ready") >= 0
    client.close()


def exercise_rdb_rebuild(executable: Path, module: Path, root: Path, prefixes: list[bytes]) -> None:
    directory = root / "rdb"
    directory.mkdir()
    server = Server(executable, module, directory, prefixes)
    client = server.client()
    tenant_a, tenant_b, _ = prefixes
    client.command("SET", tenant_a + b"persisted", "value")
    client.command("HSET", tenant_b + b"persisted", "one", "1", "two", "2")
    expected_a = client.command("MEMORY", "USAGE", tenant_a + b"persisted")
    expected_b = client.command("MEMORY", "USAGE", tenant_b + b"persisted")
    old_epoch = stats(client, tenant_a)[b"stats_epoch"]
    assert client.command("SAVE") == "OK"
    client.close()
    server.stop()

    server = Server(executable, module, directory, prefixes)
    client = server.client()
    assert usage(client, tenant_a)[b"bytes"] == expected_a
    assert usage(client, tenant_b)[b"bytes"] == expected_b
    assert status(client)[b"state"] == "ready"
    rebuilt = stats(client, tenant_a)
    assert rebuilt[b"stats_epoch"] != old_epoch
    assert rebuilt[b"peak_bytes"] == rebuilt[b"bytes"] == expected_a
    assert rebuilt[b"peak_keys"] == rebuilt[b"keys"] == 1
    assert rebuilt[b"memory_increase_bytes_total"] == 0
    assert rebuilt[b"key_count_increase_total"] == 0
    assert rebuilt[b"memory_change_events_total"] == 0
    client.close()
    server.stop()


def exercise_aof_rebuild(executable: Path, module: Path, root: Path, prefixes: list[bytes]) -> None:
    directory = root / "aof"
    directory.mkdir()
    tenant_a, tenant_b, _ = prefixes
    server = Server(executable, module, directory, prefixes, appendonly=True)
    client = server.client()
    client.command("SET", tenant_a + b"aof", "value")
    client.command("LPUSH", tenant_b + b"aof", "a", "b", "c")
    expected_a = client.command("MEMORY", "USAGE", tenant_a + b"aof")
    expected_b = client.command("MEMORY", "USAGE", tenant_b + b"aof")
    client.close()
    server.stop()

    server = Server(executable, module, directory, prefixes, appendonly=True)
    client = server.client()
    assert usage(client, tenant_a)[b"bytes"] == expected_a
    assert usage(client, tenant_b)[b"bytes"] == expected_b
    assert status(client)[b"state"] == "ready"
    rebuilt_a = stats(client, tenant_a)
    rebuilt_b = stats(client, tenant_b)
    assert rebuilt_a[b"peak_bytes"] == expected_a
    assert rebuilt_b[b"peak_bytes"] == expected_b
    assert rebuilt_a[b"memory_change_events_total"] == 0, rebuilt_a
    assert rebuilt_b[b"memory_change_events_total"] == 0, rebuilt_b
    client.close()
    server.stop()


def exercise_dynamic_load_guard(executable: Path, module: Path, root: Path) -> None:
    directory = root / "dynamic"
    directory.mkdir()
    server = Server(executable, module, directory, load_module=False)
    client = server.client()
    client.command("SET", "existing", "value")
    module = module.resolve()
    expect_error("module initialization failed", lambda: client.command("MODULE", "LOAD", str(module)))
    client.command("DEL", "existing")
    assert client.command("MODULE", "LOAD", str(module)) == "OK"
    client.close()
    server.stop()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    arguments = parser.parse_args()
    assert arguments.server.is_file(), arguments.server
    assert arguments.module.is_file(), arguments.module
    validate_metric_manifest()
    prefixes = [b"tenant-a:", b"tenant-b:", b"\x00tenant-c:"]
    with tempfile.TemporaryDirectory(prefix="tenantmem-integration-") as temporary:
        root = Path(temporary)
        live_directory = root / "live"
        live_directory.mkdir()
        server = Server(arguments.server, arguments.module, live_directory)
        try:
            exercise_live_accounting(server, prefixes)
        finally:
            server.stop()
        exercise_rdb_rebuild(arguments.server, arguments.module, root, prefixes)
        exercise_aof_rebuild(arguments.server, arguments.module, root, prefixes)
        exercise_dynamic_load_guard(arguments.server, arguments.module, root)
    print("all tenant-memory integration checks passed")


if __name__ == "__main__":
    main()
