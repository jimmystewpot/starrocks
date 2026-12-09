"""Dual-pass benchmark suite runner for ARM64 StarRocks 4.0.18 -> 4.2 wiki study."""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

EXPECTED_HITS_ROWS = 99_997_497
ARROW_SUPPORTED_VARIANTS = {"head-unpatched", "head-4.2-candidate"}

_COMPACT_RE = re.compile(r"PersistentIndex background compact l2 :.*?cost:\s*(\d+)")


def load_extended_queries_standalone(sql_path: Path) -> list[tuple[str, str]]:
    """Zero-dependency parser for -- Q43: ... through -- Q62: ... blocks."""
    text = sql_path.read_text(encoding="utf-8")
    if "-- DDL_END" in text:
        text = text.split("-- DDL_END", 1)[1]
    pattern = re.compile(r"^--\s*(Q\d+)\s*:.*$", re.MULTILINE)
    matches = list(pattern.finditer(text))
    queries: list[tuple[str, str]] = []
    for idx, match in enumerate(matches):
        name = match.group(1)
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        sql = text[start:end].strip()
        if sql:
            queries.append((name, sql))
    return queries


def validate_hits_row_count(actual_rows: int) -> None:
    if actual_rows != EXPECTED_HITS_ROWS:
        raise ValueError(f"Expected hits table to have {EXPECTED_HITS_ROWS} rows, got {actual_rows}")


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


def apply_be_cache_config(be_conf_path: Path, pass_mode: str) -> None:
    """Toggle disable_storage_page_cache and datacache_enable in be.conf for Pass A/B."""
    if pass_mode not in ("uncached", "cached"):
        raise ValueError(f"Invalid pass_mode: {pass_mode}")
    updates = (
        {"disable_storage_page_cache": "true", "datacache_enable": "false"}
        if pass_mode == "uncached"
        else {"disable_storage_page_cache": "false", "datacache_enable": "true", "datacache_mem_size": "20%"}
    )
    lines = be_conf_path.read_text(encoding="utf-8").splitlines()
    seen: set[str] = set()
    out: list[str] = []
    for ln in lines:
        key = ln.split("=", 1)[0].strip() if "=" in ln and not ln.lstrip().startswith("#") else None
        if key in updates:
            out.append(f"{key} = {updates[key]}")
            seen.add(key)
        else:
            out.append(ln)
    for k, v in updates.items():
        if k not in seen:
            out.append(f"{k} = {v}")
    be_conf_path.write_text("\n".join(out) + "\n", encoding="utf-8")


def build_parquet_ext_queries(base_uri: str, s3_props: dict[str, str] | None = None) -> list[tuple[str, str]]:
    """Build Suite 2B FILES(...) queries for P1 (ByteStreamSplit) and P2 (Nullable expand_load)."""
    base = base_uri.rstrip("/")
    extra = "".join(f', "{k}"="{v}"' for k, v in (s3_props or {}).items())
    p1 = (
        f'SELECT SUM(d1), AVG(d2), MIN(f1), MAX(f2) '
        f'FROM FILES("path"="{base}/parquet_bss.parquet", "format"="parquet"{extra});'
    )
    p2 = (
        f'SELECT COUNT(i32_15), SUM(i64_30), AVG(f64_50), SUM(i32_25), MAX(i64_40) '
        f'FROM FILES("path"="{base}/parquet_nullable.parquet", "format"="parquet"{extra});'
    )
    return [("P1", p1), ("P2", p2)]


def drop_os_caches() -> None:
    subprocess.run(["sync"], check=True)
    subprocess.run(
        ["sudo", "tee", "/proc/sys/vm/drop_caches"],
        input="3\n",
        text=True,
        stdout=subprocess.DEVNULL,
        check=True,
    )


def _hash_rows(lines: list[str]) -> str:
    h = hashlib.sha256()
    for ln in sorted(lines):
        h.update(ln.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()[:16]


def make_mysql_executor(host: str = "127.0.0.1", port: int = 9030, user: str = "root", db: str = "hits"):
    """Prefer persistent pymysql connections (avoids CLI fork+exec skew); fall back to mysql CLI."""
    try:
        import pymysql  # type: ignore

        def _exec_pymysql(sql: str) -> tuple[float, int, str]:
            conn = pymysql.connect(host=host, port=port, user=user, database=db, autocommit=True)
            try:
                t0 = time.perf_counter()
                with conn.cursor() as cur:
                    cur.execute(sql)
                    fetched = cur.fetchall()
                elapsed = time.perf_counter() - t0
                str_rows = ["\t".join("" if c is None else str(c) for c in r) for r in fetched]
                return elapsed, len(str_rows), _hash_rows(str_rows)
            finally:
                conn.close()

        return _exec_pymysql
    except ImportError:
        pass

    def _exec_cli(sql: str) -> tuple[float, int, str]:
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
        lines = proc.stdout.splitlines()
        return elapsed, len(lines), _hash_rows(lines)

    return _exec_cli


def query_scalar_int(sql: str, host: str = "127.0.0.1", port: int = 9030, user: str = "root", db: str = "hits") -> int:
    proc = subprocess.run(
        ["mysql", "-h", host, "-P", str(port), "-u", user, "-D", db, "-N", "-B", "-e", sql],
        capture_output=True,
        text=True,
        check=True,
    )
    return int(proc.stdout.strip().splitlines()[0])


def run_sql_suite(
    executor: Callable[[str], tuple[float, int, str]],
    queries: list[tuple[str, str]],
    pass_mode: str,
    drop_caches_fn: Callable[[], None] = drop_os_caches,
) -> dict:
    """Run 3 iterations per query in 'uncached' or 'cached' mode, verifying row & digest parity."""
    if pass_mode not in ("uncached", "cached"):
        raise ValueError(f"Invalid pass_mode: {pass_mode}")

    results: dict[str, dict] = {}
    for name, sql in queries:
        if pass_mode == "uncached":
            drop_caches_fn()
        r1_s, rows1, h1 = executor(sql)
        r2_s, rows2, h2 = executor(sql)
        r3_s, rows3, h3 = executor(sql)
        if rows1 != rows2 or rows2 != rows3:
            raise RuntimeError(f"Row count mismatch across runs for {name}: {rows1}, {rows2}, {rows3}")
        if h1 != h2 or h2 != h3:
            raise RuntimeError(f"Result digest mismatch across runs for {name}: {h1}, {h2}, {h3}")

        entry: dict = {
            "hot1_s": round(r2_s, 6),
            "hot2_s": round(r3_s, 6),
            "hot_min_s": round(min(r2_s, r3_s), 6),
            "rows": rows1,
            "result_hash": h1,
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
    executor: Callable[[str], tuple[float, int, str]],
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
            elapsed, _, _ = executor(sql)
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
    db: str = "hits",
    extra_headers: list[str] | None = None,
) -> dict:
    """Execute HTTP Stream Load via curl and parse JSON response."""
    url = f"http://{host}:{http_port}/api/{db}/{table}/_stream_load"
    label = f"wiki_{table}_{fmt}_{int(time.time() * 1000)}"
    cmd = [
        "curl",
        "-fsS",
        "--location-trusted",
        "-u",
        f"{user}:",
        "-H",
        "Expect:100-continue",
        "-H",
        f"label:{label}",
        "-H",
        "timeout:3600",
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


def run_pk_suite(
    executor: Callable[[str], tuple[float, int, str]],
    be_storage_dir: Path,
    be_info_log: Path,
    lookup_keys: list[tuple[int, str, int, str, int]],
) -> dict:
    """Run Suite 4B: 80M PK bulk load, 4x5M overlapping upserts + compaction, and 1k point lookups."""
    executor("TRUNCATE TABLE hits_pk;")
    t0 = time.perf_counter()
    executor(
        "INSERT INTO hits_pk SELECT CounterID, EventDate, UserID, EventTime, WatchID, "
        "RegionID, AdvEngineID, URL, Title FROM hits LIMIT 80000000;"
    )
    bulk_s = time.perf_counter() - t0

    # Measure persistent index disk usage
    du = subprocess.run(
        ["bash", "-lc", f"find {be_storage_dir} -name 'index.l*' -print0 | du -cb --files0-from=- | tail -n1 | awk '{{print $1}}'"],
        capture_output=True,
        text=True,
        check=False,
    )
    pk_index_bytes = int(du.stdout.strip()) if du.returncode == 0 and du.stdout.strip().isdigit() else 0

    # Window be.INFO from pre-Phase-2 byte offset
    pre_offset = be_info_log.stat().st_size if be_info_log.exists() else 0
    upsert_s = 0.0
    for batch_idx in range(4):
        offset = batch_idx * 5_000_000
        t_u = time.perf_counter()
        executor(
            f"INSERT INTO hits_pk SELECT CounterID, EventDate, UserID, EventTime, WatchID, "
            f"RegionID, AdvEngineID + 1, URL, Title FROM hits LIMIT 5000000 OFFSET {offset};"
        )
        upsert_s += time.perf_counter() - t_u

    # Parse compaction events emitted during Phase 2
    compaction_stats = {"events": 0, "total_ms": 0.0, "durations_ms": []}
    if be_info_log.exists():
        log_text = be_info_log.read_text(encoding="utf-8", errors="ignore")[pre_offset:]
        compaction_stats = parse_pk_compaction_logs(log_text)

    # Phase 3: 1,000 randomized point lookups
    lat_ms: list[float] = []
    for cid, edate, uid, etime, wid in lookup_keys:
        elapsed, _, _ = executor(
            f"SELECT URL FROM hits_pk WHERE CounterID={cid} AND EventDate='{edate}' "
            f"AND UserID={uid} AND EventTime='{etime}' AND WatchID={wid};"
        )
        lat_ms.append(elapsed * 1000.0)
    lat_ms.sort()
    p50 = lat_ms[len(lat_ms) // 2] if lat_ms else 0.0
    p99 = lat_ms[max(0, int(len(lat_ms) * 0.99) - 1)] if lat_ms else 0.0

    return {
        "bulk_load_s": round(bulk_s, 3),
        "bulk_load_rows_per_sec": round(80_000_000 / bulk_s, 2) if bulk_s > 0 else 0.0,
        "pk_index_bytes": pk_index_bytes,
        "upsert_20m_s": round(upsert_s, 3),
        "compaction_events": compaction_stats["events"],
        "compaction_total_ms": round(compaction_stats["total_ms"], 2),
        "lookup_count": len(lat_ms),
        "lookup_p50_ms": round(p50, 3),
        "lookup_p99_ms": round(p99, 3),
    }


def load_clickbench_queries(sql_path: Path) -> list[tuple[str, str]]:
    lines = [
        ln.strip()
        for ln in sql_path.read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.strip().startswith("--")
    ]
    return [(f"Q{idx}", ln) for idx, ln in enumerate(lines)]


def main() -> None:
    parser = argparse.ArgumentParser(description="Run ARM64 4.0->4.2 wiki benchmark suites")
    parser.add_argument("--variant", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--clickbench-sql", type=Path, required=True)
    parser.add_argument("--extended-sql", type=Path, default=Path(__file__).resolve().parent / "queries_extended.sql")
    parser.add_argument("--pass-mode", choices=["uncached", "cached"], required=True)
    parser.add_argument("--suite", choices=["native", "parquet", "extended", "csv", "pk", "arrow"], required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9030)
    parser.add_argument("--http-port", type=int, default=8030)
    parser.add_argument("--db", default="hits")
    parser.add_argument("--input-file", type=Path)
    parser.add_argument("--parquet-ext-uri", default="")
    parser.add_argument("--be-storage-dir", type=Path, default=Path("/data/starrocks/storage"))
    parser.add_argument("--be-info-log", type=Path, default=Path("/data/starrocks/be/log/be.INFO"))
    args = parser.parse_args()

    out_dir = args.output_dir / args.variant
    out_dir.mkdir(parents=True, exist_ok=True)
    executor = make_mysql_executor(host=args.host, port=args.port, db=args.db)
    executor("SET GLOBAL enable_query_cache = false;")

    if args.suite == "native":
        actual_rows = query_scalar_int("SELECT COUNT(*) FROM hits;", host=args.host, port=args.port, db=args.db)
        validate_hits_row_count(actual_rows)
        queries = load_clickbench_queries(args.clickbench_sql)
        res = run_sql_suite(executor, queries, args.pass_mode)
        (out_dir / f"suite1_native_{args.pass_mode}.json").write_text(json.dumps(res, indent=2) + "\n")
    elif args.suite == "parquet":
        queries = load_clickbench_queries(args.clickbench_sql)
        if args.parquet_ext_uri:
            queries.extend(build_parquet_ext_queries(args.parquet_ext_uri))
        res = run_sql_suite(executor, queries, args.pass_mode)
        (out_dir / f"suite2_parquet_{args.pass_mode}.json").write_text(json.dumps(res, indent=2) + "\n")
    elif args.suite == "extended":
        queries = load_extended_queries_standalone(args.extended_sql)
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
    elif args.suite == "pk":
        # Sample 1,000 existing keys from hits for deterministic point lookups
        proc = subprocess.run(
            [
                "mysql",
                "-h",
                args.host,
                "-P",
                str(args.port),
                "-u",
                "root",
                "-D",
                args.db,
                "-N",
                "-B",
                "-e",
                "SELECT CounterID, EventDate, UserID, EventTime, WatchID FROM hits LIMIT 1000;",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        keys = []
        for ln in proc.stdout.splitlines():
            parts = ln.split("\t")
            if len(parts) == 5:
                keys.append((int(parts[0]), parts[1], int(parts[2]), parts[3], int(parts[4])))
        res = run_pk_suite(executor, args.be_storage_dir, args.be_info_log, keys)
        (out_dir / "suite4b_pk.json").write_text(json.dumps(res, indent=2) + "\n")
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
