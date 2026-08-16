#!/usr/bin/env python3
"""Deterministic mixed-type drift test for tenant memory accounting."""

from __future__ import annotations

import argparse
import random
import tempfile
from pathlib import Path

from integration import Server, assert_prefix_exact, status, unmatched


def validate(server: Server, prefixes: list[bytes]) -> None:
    client = server.client()
    try:
        for prefix in prefixes:
            assert_prefix_exact(client, prefix)
        current = status(client)
        assert current[b"state"] == "ready", current
        assert current[b"errors"] == 0, current
        assert unmatched(client)[b"keys"] == 0
    finally:
        client.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    parser.add_argument("--operations", type=int, default=10000)
    arguments = parser.parse_args()

    prefixes = [f"tenant-{index:02d}:".encode() for index in range(16)]
    random_generator = random.Random(20260815)
    with tempfile.TemporaryDirectory(prefix="tenantmem-stress-") as temporary:
        server = Server(
            arguments.server,
            arguments.module,
            Path(temporary),
            prefixes,
        )
        client = server.client()
        try:
            for operation in range(arguments.operations):
                prefix = random_generator.choices(
                    prefixes,
                    weights=[1.0 / (rank + 1) for rank in range(len(prefixes))],
                    k=1,
                )[0]
                index = random_generator.randrange(32)
                field = f"field-{random_generator.randrange(2048)}".encode()
                value = random_generator.randbytes(random_generator.randrange(1, 2049))
                kind = random_generator.randrange(12)
                if kind == 0:
                    client.command("SET", prefix + f"string-{index}".encode(), value)
                elif kind == 1:
                    client.command("APPEND", prefix + f"string-{index}".encode(), value[:64])
                elif kind == 2:
                    client.command("HSET", prefix + f"hash-{index}".encode(), field, value)
                elif kind == 3:
                    client.command("HDEL", prefix + f"hash-{index}".encode(), field)
                elif kind == 4:
                    client.command("SADD", prefix + f"set-{index}".encode(), field + value[:32])
                elif kind == 5:
                    client.command("SREM", prefix + f"set-{index}".encode(), field + value[:32])
                elif kind == 6:
                    client.command(
                        "ZADD",
                        prefix + f"zset-{index}".encode(),
                        random_generator.randrange(100000),
                        field + value[:32],
                    )
                elif kind == 7:
                    client.command("ZREM", prefix + f"zset-{index}".encode(), field + value[:32])
                elif kind == 8:
                    client.command("LPUSH", prefix + f"list-{index}".encode(), value)
                    client.command("LTRIM", prefix + f"list-{index}".encode(), 0, 127)
                elif kind == 9:
                    client.command("LPOP", prefix + f"list-{index}".encode())
                elif kind == 10:
                    client.command(
                        "XADD",
                        prefix + f"stream-{index}".encode(),
                        "MAXLEN",
                        "~",
                        128,
                        "*",
                        field,
                        value[:128],
                    )
                else:
                    client.command("DEL", prefix + f"string-{index}".encode())

                if (operation + 1) % 500 == 0:
                    client.close()
                    validate(server, prefixes)
                    client = server.client()
        finally:
            client.close()
            server.stop()
    print(f"tenant-memory drift stress passed ({arguments.operations} operations)")


if __name__ == "__main__":
    main()
