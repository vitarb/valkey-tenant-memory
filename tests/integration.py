#!/usr/bin/env python3
"""End-to-end validation against a Valkey server with KeyMemoryDelta support."""

from __future__ import annotations

import argparse
import base64
import contextlib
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
    def __init__(self, port: int):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.file = self.socket.makefile("rb")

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
        raise ValueError(f"unsupported RESP marker {marker!r}")


def map_reply(reply: list) -> dict[bytes, object]:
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

    def client(self) -> Client:
        return Client(self.port)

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


def usage(client: Client, prefix: bytes, db: int | str = "ALL") -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.USAGE", prefix, "DB", db))


def unmatched(client: Client, db: int | str = "ALL") -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.UNMATCHED", "DB", db))


def status(client: Client) -> dict[bytes, object]:
    return map_reply(client.command("TENANTMEM.STATUS"))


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

    tenant_a, tenant_b, tenant_binary = prefixes
    expect_error(
        "prefix-free",
        lambda: client.command("CONFIG", "SET", "tenantmem.prefixes", encode_prefixes([b"a", b"ab"])),
    )
    assert usage(client, tenant_a)[b"keys"] == 0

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
    assert client.command("MULTI") == "OK"
    assert client.command("SET", tenant_a + b"transaction", "one") == "QUEUED"
    assert client.command("APPEND", tenant_a + b"transaction", "two") == "QUEUED"
    assert client.command("APPEND", tenant_a + b"transaction", "three") == "QUEUED"
    client.command("EXEC")
    assert status(client)[b"events"] - events_before == 1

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
    client.command("SELECT", 2)
    client.command("FLUSHDB")
    assert usage(client, tenant_a, 2)[b"keys"] == 0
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
    assert client.command("SAVE") == "OK"
    client.close()
    server.stop()

    server = Server(executable, module, directory, prefixes)
    client = server.client()
    assert usage(client, tenant_a)[b"bytes"] == expected_a
    assert usage(client, tenant_b)[b"bytes"] == expected_b
    assert status(client)[b"state"] == "ready"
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
