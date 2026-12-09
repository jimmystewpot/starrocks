"""Dual-pass benchmark suite runner for ARM64 StarRocks 4.0.18 -> 4.2 wiki study."""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from scripts.benchmarks.arm64_42_wiki.gen_datasets import load_extended_queries

EXPECTED_HITS_ROWS = 99_997_497
ARROW_SUPPORTED_VARIANTS = {"head-unpatched", "head-4.2-candidate"}

_COMPACT_RE = re.compile(r"PersistentIndex background compact l2 :.*?cost:\s*(\d+)")


def validate_hits_row_count(actual_rows: int) -> None:
    if actual_rows != EXPECTED_HITS_ROWS:
        raise ValueError(
            f"Expected hits table to have {EXPECTED_HITS_ROWS} rows, got {actual_rows}"
        )


def should_run_arrow_preview(variant: str) -> bool:
    return variant in ARROW_SUPPORTED_VARIANTS


def parse_pk_compaction_logs(log_text: str) -> dict:
    """Parse PersistentIndex background compact l2 cost (nanoseconds) from be.INFO."""
    durations_ms: list[float] = []
    for match in _COMPACT_RE.finditer(log_text):
        durations_ms.append(int(match.group(1)) / 1_000_000.0)
    return {
        "events": len(durations_ms),
        "total_ms": sum(durations_ms),
        "durations_ms": durations_ms,
    }


def drop_os_caches() -> None:
    subprocess.run(["sync"], check=True)
    subprocess.run(
        ["sudo", "tee", "/proc/sys/vm/drop_caches"],
        input="3\n",
        text=True,
        stdout=subprocess.DEVNULL,
        check=True,
    )


def make_mysql_executor(host: str = "127.0.0.1", port: int = 9030, user: str = "root", db: str = "default"):
    def _exec(sql: str) -> tuple[float, int]:
        t0 = time.perf_counter()
        proc = subprocess.run(
            ["mysql", "-h", host, "-P", str(port), "-u", user, "-D", db, "-N", "-B", "-e", sql],
            capture_output=True,
            text=True,
            check=False,
        )
        elapsed = time.perf_counter() - t0
        if proc.returncode != 0:
            raise RuntimeError(f"MySQL query failed ({proc.returncode}): {proc.stderr.strip()}")
        rows = len([line for line in proc.stdout.splitlines() if line != ""])
        return elapsed, rows

    return _exec


def run_sql_suite(
    executor: Callable[[str], tuple[float, int]],
    queries: list[tuple[str, str]],
    pass_mode: str,
    drop_caches_fn: Callable[[], None] = drop_os_caches,
) -> dict:
    """Run 3 iterations per query in either 'uncached' or 'cached' mode."""
    if pass_mode not in ("uncached", "cached"):
        raise ValueError(f"Invalid pass_mode: {pass_mode}")

    results: dict[str, dict] = {}
    for name, sql in queries:
        if pass_mode == "uncached":
            drop_caches_fn()
        r1_s, rows1 = executor(sql)
        r2_s, rows2 = executor(sql)
        r3_s, rows3 = executor(sql)
        if rows1 != rows2 or rows2 != rows3:
            raise RuntimeError(f"Row count mismatch across runs for {name}: {rows1}, {rows2}, {rows3}")

        entry: dict = {
            "hot1_s": round(r2_s, 6),
            "hot2_s": round(r3_s, 6),
            "hot_min_s": round(min(r2_s, r3_s), 6),
            "rows": rows1,
        }
        if pass_mode == "uncached":
            entry["cold_s"] = round(r1_s, 6)
        else:
            entry["warmup_s"] = round(r1_s, 6)
        results[name] = entry

    return {
        "pass_mode": pass_mode,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "query_count": len(results),
        "results": results,
    }


def run_concurrent_q61(
    executor: Callable[[str], tuple[float, int]],
    sql: str,
    threads: int = 16,
    iters_per_thread: int = 20,
) -> dict:
    """Stress QueryStatistics lock contention (#83907) with concurrent analytical queries."""
    latencies_ms: list[float] = []
    t_start = time.perf_counter()

    def _worker() -> list[float]:
        local: list[float] = []
        for _ in range(iters_per_thread):
            elapsed, _ = executor(sql)
            local.append(elapsed * 1000.0)
        return local

    with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as pool:
        for batch in pool.map(lambda _: _worker(), range(threads)):
            latencies_ms.extend(batch)

    total_s = time.perf_counter() - t_start
    latencies_ms.sort()
    p95_idx = max(0, int(len(latencies_ms) * 0.95) - 1)
    return {
        "threads": threads,
        "total_queries": len(latencies_ms),
        "total_s": round(total_s, 4),
        "qps": round(len(latencies_ms) / total_s, 2) if total_s > 0 else 0.0,
        "p95_ms": round(latencies_ms[p95_idx], 3) if latencies_ms else 0.0,
    }


def run_stream_load(
    file_path: Path,
    table: str,
    fmt: str,
    host: str = "127.0.0.1",
    http_port: int = 8030,
    user: str = "root",
    db: str = "default",
    extra_headers: list[str] | None = None,
) -> dict:
    """Execute HTTP Stream Load via curl and parse JSON response."""
    url = f"http://{host}:{http_port}/api/{db}/{table}/_stream_load"
    cmd = [
        "curl",
        "-sS",
        "--location-trusted",
        "-u",
        f"{user}:",
        "-H",
        "Expect:100-continue",
        "-H",
        f"format:{fmt}",
    ]
    for hdr in extra_headers or []:
        cmd.extend(["-H", hdr])
    cmd.extend(["-T", str(file_path), url])

    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    elapsed = time.perf_counter() - t0
    resp = json.loads(proc.stdout)
    if resp.get("Status") != "Success":
        raise RuntimeError(f"Stream Load failed: {resp}")
    loaded_rows = int(resp.get("NumberLoadedRows", 0))
    load_bytes = int(resp.get("LoadBytes", 0))
    return {
        "format": fmt,
        "wall_s": round(elapsed, 4),
        "loaded_rows": loaded_rows,
        "load_bytes": load_bytes,
        "rows_per_sec": round(loaded_rows / elapsed, 2) if elapsed > 0 else 0.0,
        "mb_per_sec": round((load_bytes / (1024 * 1024)) / elapsed, 2) if elapsed > 0 else 0.0,
    }


def load_clickbench_queries(sql_path: Path) -> list[tuple[str, str]]:
    lines = [ln.strip() for ln in sql_path.read_text(encoding="utf-8").splitlines() if ln.strip() and not ln.strip().startswith("--")]
    return [(f"Q{idx}", ln) for idx, ln in enumerate(lines)]


def main() -> None:
    parser = argparse.ArgumentParser(description="Run ARM64 4.0->4.2 wiki benchmark suites")
    parser.add_argument("--variant", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--clickbench-sql", type=Path, required=True)
    parser.add_argument("--extended-sql", type=Path, default=Path("scripts/benchmarks/arm64_42_wiki/queries_extended.sql"))
    parser.add_argument("--pass-mode", choices=["uncached", "cached"], required=True)
    parser.add_argument("--suite", choices=["native", "parquet", "extended", "csv", "arrow"], required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9030)
    parser.add_argument("--http-port", type=int, default=8030)
    parser.add_argument("--db", default="default")
    parser.add_argument("--input-file", type=Path)
    args = parser.parse_args()

    out_dir = args.output_dir / args.variant
    out_dir.mkdir(parents=True, exist_ok=True)
    executor = make_mysql_executor(host=args.host, port=args.port, db=args.db)
    executor("SET GLOBAL enable_query_cache = false;")

    if args.suite == "native":
        _, _ = executor("SELECT COUNT(*) FROM hits;")
        queries = load_clickbench_queries(args.clickbench_sql)
        res = run_sql_suite(executor, queries, args.pass_mode)
        (out_dir / f"suite1_native_{args.pass_mode}.json").write_text(json.dumps(res, indent=2) + "\n")
    elif args.suite == "parquet":
        queries = load_clickbench_queries(args.clickbench_sql)
        res = run_sql_suite(executor, queries, args.pass_mode)
        (out_dir / f"suite2_parquet_{args.pass_mode}.json").write_text(json.dumps(res, indent=2) + "\n")
    elif args.suite == "extended":
        queries = load_extended_queries(args.extended_sql)
        serial_queries = [(n, s) for n, s in queries if n != "Q61"]
        q61_sql = next((s for n, s in queries if n == "Q61"), "")
        res = run_sql_suite(executor, serial_queries, args.pass_mode)
        if q61_sql:
            res["q61_concurrency"] = run_concurrent_q61(executor, q61_sql)
        (out_dir / f"suite3_extended_{args.pass_mode}.json").write_text(json.dumps(res, indent=2) + "\n")
    elif args.suite == "csv":
        if not args.input_file:
            raise ValueError("--input-file required for csv suite")
        runs = []
        for _ in range(3):
            executor("TRUNCATE TABLE hits_csv_multibyte;")
            runs.append(
                run_stream_load(
                    args.input_file,
                    table="hits_csv_multibyte",
                    fmt="csv",
                    host=args.host,
                    http_port=args.http_port,
                    db=args.db,
                    extra_headers=["column_separator:||", "row_delimiter:@@\\n"],
                )
            )
        (out_dir / "suite4a_csv_multibyte.json").write_text(json.dumps({"runs": runs}, indent=2) + "\n")
    elif args.suite == "arrow":
        if not should_run_arrow_preview(args.variant):
            print(f"Skipping Suite 5 Arrow Preview for {args.variant} (not supported in 4.0/4.1)")
            return
        if not args.input_file:
            raise ValueError("--input-file required for arrow suite")
        runs = []
        for _ in range(3):
            executor("TRUNCATE TABLE hits_arrow_preview;")
            runs.append(
                run_stream_load(
                    args.input_file,
                    table="hits_arrow_preview",
                    fmt="arrow",
                    host=args.host,
                    http_port=args.http_port,
                    db=args.db,
                )
            )
        (out_dir / "suite5_arrow_preview.json").write_text(json.dumps({"runs": runs}, indent=2) + "\n")


if __name__ == "__main__":
    main()
