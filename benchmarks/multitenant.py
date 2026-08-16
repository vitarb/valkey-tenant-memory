#!/usr/bin/env python3
"""Order-balanced benchmark for realistic prefix-partitioned workloads."""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from integration import Client, ResponseError, encode_prefixes, free_port, memory_sum, scan_keys, status, usage


PROFILE_PATTERNS = {
    "set": [["SET", "{prefix}string:__rand_int__", "__data__"]],
    "churn": [
        ["SET", "{prefix}ephemeral:__rand_1st__", "__data__"],
        ["DEL", "{prefix}ephemeral:__rand_1st__"],
    ],
    "mixed": [
        ["GET", "{prefix}string:__rand_int__"],
        ["GET", "{prefix}string:__rand_int__"],
        ["SET", "{prefix}string:__rand_int__", "__data__"],
        ["HGET", "{prefix}hash:__rand_int__", "field"],
        ["HSET", "{prefix}hash:__rand_int__", "field", "__data__"],
        ["ZSCORE", "{prefix}zset:__rand_int__", "member"],
        ["ZADD", "{prefix}zset:__rand_int__", "1", "member"],
        ["LRANGE", "{prefix}list:__rand_int__", "0", "3"],
        ["LPUSH", "{prefix}list:__rand_int__", "__data__"],
        ["LTRIM", "{prefix}list:__rand_int__", "0", "15"],
        ["EXPIRE", "{prefix}string:__rand_int__", "600"],
    ],
    "collections": [
        ["HGET", "{prefix}hash:__rand_int__", "field"],
        ["HSET", "{prefix}hash:__rand_int__", "field", "__data__"],
        ["ZSCORE", "{prefix}zset:__rand_int__", "member"],
        ["ZADD", "{prefix}zset:__rand_int__", "1", "member"],
        ["LPUSH", "{prefix}list:__rand_int__", "__data__"],
        ["LTRIM", "{prefix}list:__rand_int__", "0", "15"],
    ],
}


def build_profile(name: str, prefixes: list[bytes], command_count: int = 66) -> list[str]:
    random_generator = random.Random(f"20260815-{name}")
    weights = [1.0 / math.pow(rank + 1, 1.1) for rank in range(len(prefixes))]
    tenants = random_generator.choices(range(len(prefixes)), weights=weights, k=command_count)
    patterns = PROFILE_PATTERNS[name]
    commands: list[str] = []
    for index, tenant in enumerate(tenants):
        prefix = prefixes[tenant].decode()
        commands.extend(part.format(prefix=prefix) for part in patterns[index % len(patterns)])
        if index + 1 != command_count:
            commands.append(";")
    return commands


def build_preload(prefixes: list[bytes]) -> list[str]:
    commands: list[str] = []
    for index, prefix in enumerate(prefixes):
        commands.extend(("SET", prefix.decode() + "string:__rand_int__", "__data__"))
        if index + 1 != len(prefixes):
            commands.append(";")
    return commands


class BenchServer:
    def __init__(
        self,
        executable: Path,
        module: Path,
        directory: Path,
        server_cpu: int,
        registry: list[bytes] | None,
    ):
        self.port = free_port()
        command = [
            "taskset", "-c", str(server_cpu), str(executable.resolve()),
            "--bind", "127.0.0.1", "--port", str(self.port),
            "--protected-mode", "no", "--save", "", "--appendonly", "no",
            "--dir", str(directory),
        ]
        if registry is not None:
            command.extend(("--loadmodule", str(module.resolve())))
            command.extend(("--tenantmem.prefixes", encode_prefixes(registry)))
        self.log = (directory / "server.log").open("wb")
        self.process = subprocess.Popen(command, stdout=self.log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                self.log.flush()
                raise RuntimeError((directory / "server.log").read_text())
            try:
                client = Client(self.port)
                if client.command("PING") == "PONG":
                    client.close()
                    return
            except (OSError, EOFError):
                time.sleep(0.02)
        raise TimeoutError("benchmark server did not start")

    def stop(self) -> None:
        if self.process.poll() is None:
            try:
                client = Client(self.port)
                client.command("SHUTDOWN", "NOSAVE")
            except (OSError, EOFError, ResponseError, ValueError):
                pass
            self.process.wait(timeout=10)
        self.log.close()


def benchmark_command(
    benchmark: Path,
    cpus: str,
    port: int,
    commands: list[str],
    duration: int | None = None,
    warmup: int = 0,
    requests: int | None = None,
) -> list[str]:
    command = [
        "taskset", "-c", cpus, str(benchmark.resolve()),
        "-p", str(port), "--threads", "8", "-c", "128", "-P", "16",
        "-r", "20000", "-d", "128", "--seed", "20260815", "--csv",
    ]
    if requests is not None:
        command.extend(("-n", str(requests)))
    else:
        command.extend(("--duration", str(duration), "--warmup", str(warmup)))
    command.append("--")
    command.extend(commands)
    return command


def run_benchmark(command: list[str]) -> dict[str, float | str]:
    try:
        completed = subprocess.run(command, text=True, capture_output=True, check=True)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(f"benchmark failed:\n{error.stdout}\n{error.stderr}") from error
    rows = list(csv.reader(completed.stdout.splitlines()))
    if len(rows) < 2:
        raise RuntimeError(f"unexpected benchmark output: {completed.stdout}\n{completed.stderr}")
    values = rows[-1]
    return {
        "title": values[0],
        "rps": float(values[1]),
        "avg_ms": float(values[2]),
        "min_ms": float(values[3]),
        "p50_ms": float(values[4]),
        "p95_ms": float(values[5]),
        "p99_ms": float(values[6]),
        "max_ms": float(values[7]),
    }


def validate_reporting(port: int, active_prefixes: list[bytes]) -> None:
    client = Client(port)
    current_status = status(client)
    assert current_status[b"state"] == "ready", current_status
    assert current_status[b"errors"] == 0, current_status
    assert current_status[b"keys"] == client.command("DBSIZE"), current_status
    sampled = active_prefixes[:5] + active_prefixes[-5:]
    for prefix in sampled:
        keys = scan_keys(client, prefix)
        reported = usage(client, prefix, 0)
        assert reported[b"keys"] == len(keys), (prefix, reported, len(keys))
        assert reported[b"bytes"] == memory_sum(client, keys), (prefix, reported)
    client.close()


def summarize(results: list[dict], has_unpatched: bool, has_baseline_module: bool) -> dict:
    summary: dict[str, dict] = {}
    groups = {(row["profile"], row["condition"]) for row in results}
    for profile, condition in sorted(groups):
        rows = [row for row in results if row["profile"] == profile and row["condition"] == condition]
        summary[f"{profile}/{condition}"] = {
            "median_rps": statistics.median(row["rps"] for row in rows),
            "median_p50_ms": statistics.median(row["p50_ms"] for row in rows),
            "median_p99_ms": statistics.median(row["p99_ms"] for row in rows),
            "rps_samples": [row["rps"] for row in rows],
        }
    for profile in PROFILE_PATTERNS:
        baseline_row = summary.get(f"{profile}/unloaded")
        for condition in ("64-tenants", "1024-tenants"):
            current_row = summary.get(f"{profile}/{condition}")
            if current_row is None:
                continue
            if baseline_row is not None:
                baseline = baseline_row["median_rps"]
                current_row["rps_change_percent"] = (
                    current_row["median_rps"] / baseline - 1
                ) * 100
            value = summary[f"{profile}/{condition}"]["median_rps"]
            if has_baseline_module and f"{profile}/{condition}-prior" in summary:
                prior = summary[f"{profile}/{condition}-prior"]["median_rps"]
                current_row["incremental_change_percent"] = (value / prior - 1) * 100
        if has_unpatched and baseline_row is not None:
            unpatched = summary[f"{profile}/unpatched"]["median_rps"]
            baseline_row["core_change_percent"] = (baseline_row["median_rps"] / unpatched - 1) * 100
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--benchmark", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    parser.add_argument("--baseline-module", type=Path)
    parser.add_argument(
        "--incremental-only",
        action="store_true",
        help="run adjacent current/prior 64-tenant pairs only",
    )
    parser.add_argument("--baseline-server", type=Path)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--duration", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--server-cpu", type=int, default=2)
    parser.add_argument("--client-cpus", default="4-11")
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args()

    active_prefixes = [f"tenant-{index:04d}:".encode() for index in range(64)]
    large_registry = [f"tenant-{index:04d}:".encode() for index in range(1024)]
    conditions = {
        "unloaded": (arguments.server, None, None),
        "64-tenants": (arguments.server, arguments.module, active_prefixes),
        "1024-tenants": (arguments.server, arguments.module, large_registry),
    }
    if arguments.baseline_module:
        conditions.update(
            {
                "64-tenants-prior": (
                    arguments.server,
                    arguments.baseline_module,
                    active_prefixes,
                ),
                "1024-tenants-prior": (
                    arguments.server,
                    arguments.baseline_module,
                    large_registry,
                ),
            }
        )
    if arguments.incremental_only:
        if not arguments.baseline_module:
            parser.error("--incremental-only requires --baseline-module")
        conditions = {
            "64-tenants": conditions["64-tenants"],
            "64-tenants-prior": conditions["64-tenants-prior"],
        }
    if arguments.baseline_server:
        conditions = {"unpatched": (arguments.baseline_server, None, None), **conditions}
    results: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="tenantmem-benchmark-") as temporary:
        root = Path(temporary)
        condition_names = list(conditions)
        orders = [
            condition_names,
            list(reversed(condition_names)),
            condition_names[1:] + condition_names[:1],
            condition_names[2:] + condition_names[:2],
        ]
        for profile in PROFILE_PATTERNS:
            commands = build_profile(profile, active_prefixes)
            for repetition in range(arguments.repetitions):
                for condition in orders[repetition % len(orders)]:
                    run_directory = root / f"{profile}-{repetition}-{condition}"
                    run_directory.mkdir()
                    executable, module, registry = conditions[condition]
                    server = BenchServer(
                        executable,
                        module or arguments.module,
                        run_directory,
                        arguments.server_cpu,
                        registry,
                    )
                    try:
                        preload = benchmark_command(
                            arguments.benchmark,
                            arguments.client_cpus,
                            server.port,
                            build_preload(active_prefixes),
                            requests=50000,
                        )
                        subprocess.run(preload, text=True, capture_output=True, check=True)
                        command = benchmark_command(
                            arguments.benchmark,
                            arguments.client_cpus,
                            server.port,
                            commands,
                            duration=arguments.duration,
                            warmup=arguments.warmup,
                        )
                        row = run_benchmark(command)
                        row.pop("title", None)
                        row.update(
                            profile=profile,
                            condition=condition,
                            repetition=repetition,
                        )
                        results.append(row)
                        print(json.dumps(row), flush=True)
                        if condition == "1024-tenants" and repetition == arguments.repetitions - 1:
                            validate_reporting(server.port, active_prefixes)
                    finally:
                        server.stop()

    output = {
        "metadata": {
            "server_cpu": arguments.server_cpu,
            "client_cpus": arguments.client_cpus,
            "repetitions": arguments.repetitions,
            "duration_seconds": arguments.duration,
            "warmup_seconds": arguments.warmup,
            "pipeline": 16,
            "clients": 128,
            "threads": 8,
            "active_tenants": 64,
            "distribution": "Zipf exponent 1.1",
            "governor": Path(f"/sys/devices/system/cpu/cpu{arguments.server_cpu}/cpufreq/scaling_governor").read_text().strip(),
        },
        "results": results,
        "summary": summarize(
            results,
            arguments.baseline_server is not None,
            arguments.baseline_module is not None,
        ),
    }
    rendered = json.dumps(output, indent=2, sort_keys=True)
    if arguments.output:
        arguments.output.write_text(rendered + "\n")
    print(rendered)


if __name__ == "__main__":
    main()
