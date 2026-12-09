"""Synthetic Parquet, multi-byte CSV, and Arrow IPC dataset generator for ARM64 4.0->4.2 wiki benchmarks."""

from __future__ import annotations

import argparse
import random
import re
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

BATCH_SIZE = 500_000


def generate_parquet_bss(output_path: Path, num_rows: int, seed: int = 42) -> dict:
    """Write 4 float64 + 4 float32 columns with BYTE_STREAM_SPLIT encoding (PR #86248)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    schema = pa.schema(
        [
            ("d1", pa.float64()),
            ("d2", pa.float64()),
            ("d3", pa.float64()),
            ("d4", pa.float64()),
            ("f1", pa.float32()),
            ("f2", pa.float32()),
            ("f3", pa.float32()),
            ("f4", pa.float32()),
        ]
    )
    remaining = num_rows
    with pq.ParquetWriter(
        output_path,
        schema,
        use_dictionary=False,
        use_byte_stream_split=True,
        compression="ZSTD",
    ) as writer:
        while remaining > 0:
            n = min(BATCH_SIZE, remaining)
            batch = pa.RecordBatch.from_arrays(
                [
                    pa.array([rng.uniform(-1e6, 1e6) for _ in range(n)], type=pa.float64()),
                    pa.array([rng.uniform(0.0, 1e5) for _ in range(n)], type=pa.float64()),
                    pa.array([rng.gauss(0.0, 100.0) for _ in range(n)], type=pa.float64()),
                    pa.array([rng.uniform(-100.0, 100.0) for _ in range(n)], type=pa.float64()),
                    pa.array([rng.uniform(-1e4, 1e4) for _ in range(n)], type=pa.float32()),
                    pa.array([rng.uniform(0.0, 1e3) for _ in range(n)], type=pa.float32()),
                    pa.array([rng.gauss(0.0, 10.0) for _ in range(n)], type=pa.float32()),
                    pa.array([rng.uniform(-10.0, 10.0) for _ in range(n)], type=pa.float32()),
                ],
                schema=schema,
            )
            writer.write_batch(batch)
            remaining -= n
    return {"path": str(output_path), "rows": num_rows, "encoding": "BYTE_STREAM_SPLIT"}


def generate_parquet_nullable(output_path: Path, num_rows: int, seed: int = 42) -> dict:
    """Write INT, BIGINT, and DOUBLE columns with 15%-50% NULL density (PR #86243)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    schema = pa.schema(
        [
            ("i32_15", pa.int32()),
            ("i64_30", pa.int64()),
            ("f64_50", pa.float64()),
            ("i32_25", pa.int32()),
            ("i64_40", pa.int64()),
        ]
    )
    remaining = num_rows
    with pq.ParquetWriter(output_path, schema, compression="ZSTD") as writer:
        while remaining > 0:
            n = min(BATCH_SIZE, remaining)
            batch = pa.RecordBatch.from_arrays(
                [
                    pa.array([None if rng.random() < 0.15 else rng.randint(0, 100000) for _ in range(n)], type=pa.int32()),
                    pa.array([None if rng.random() < 0.30 else rng.randint(0, 10**9) for _ in range(n)], type=pa.int64()),
                    pa.array([None if rng.random() < 0.50 else rng.uniform(0.0, 1e5) for _ in range(n)], type=pa.float64()),
                    pa.array([None if rng.random() < 0.25 else rng.randint(-50000, 50000) for _ in range(n)], type=pa.int32()),
                    pa.array([None if rng.random() < 0.40 else rng.randint(0, 10**12) for _ in range(n)], type=pa.int64()),
                ],
                schema=schema,
            )
            writer.write_batch(batch)
            remaining -= n
    return {"path": str(output_path), "rows": num_rows}


def generate_csv_and_arrow(output_dir: Path, num_rows: int, seed: int = 42) -> dict:
    """Write identical 15-column dataset as multi-byte CSV (|| / @@\\n) and Arrow IPC Stream."""
    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / "hits_csv_multibyte.csv"
    arrow_path = output_dir / "hits_arrow_ipc.arrow"
    rng = random.Random(seed)

    schema = pa.schema(
        [
            ("watch_id", pa.int64()),
            ("counter_id", pa.int32()),
            ("event_date", pa.string()),
            ("user_id", pa.int64()),
            ("region_id", pa.int32()),
            ("adv_engine_id", pa.int16()),
            ("is_refresh", pa.int8()),
            ("resolution_width", pa.int16()),
            ("resolution_height", pa.int16()),
            ("os_id", pa.int16()),
            ("user_agent", pa.int16()),
            ("url", pa.string()),
            ("referer", pa.string()),
            ("title", pa.string()),
            ("search_phrase", pa.string()),
        ]
    )

    urls = [
        "http://yandex.ru/yandsearch?text=starrocks",
        "http://google.com/search?q=analytics",
        "https://example.org/docs/index.html",
        "https://news.site.net/article/12345.php",
    ]
    titles = [
        "  StarRocks Analytics Engine  ",
        "ClickBench Performance Guide",
        "  Cloud Native Lakehouse  ",
        "Vectorized Execution Overview",
    ]
    phrases = ["", "starrocks", "clickbench arm64", "arrow stream load"]

    remaining = num_rows
    offset = 0
    with open(csv_path, "w", encoding="utf-8") as csv_f, open(arrow_path, "wb") as arrow_f:
        with ipc.new_stream(arrow_f, schema) as arrow_writer:
            while remaining > 0:
                n = min(BATCH_SIZE, remaining)
                cols: list[list] = [[] for _ in range(15)]
                csv_lines: list[str] = []
                for i in range(n):
                    wid = offset + i + 1
                    cid = rng.randint(1, 1000)
                    edate = f"2013-07-{(wid % 28) + 1:02d}"
                    uid = rng.randint(1, 10**9)
                    rid = rng.randint(1, 500)
                    adv = rng.randint(0, 32)
                    ref = rng.randint(0, 1)
                    rw = rng.choice((1280, 1920, 2560))
                    rh = rng.choice((720, 1080, 1440))
                    os_id = rng.randint(1, 50)
                    ua = rng.randint(1, 200)
                    url = urls[wid % len(urls)]
                    referer = urls[(wid + 1) % len(urls)]
                    title = titles[wid % len(titles)]
                    phrase = phrases[wid % len(phrases)]

                    row = (wid, cid, edate, uid, rid, adv, ref, rw, rh, os_id, ua, url, referer, title, phrase)
                    for idx, val in enumerate(row):
                        cols[idx].append(val)
                    csv_lines.append("||".join(str(v) for v in row) + "@@\n")

                csv_f.writelines(csv_lines)
                batch = pa.RecordBatch.from_arrays(
                    [pa.array(cols[i], type=schema.field(i).type) for i in range(15)],
                    schema=schema,
                )
                arrow_writer.write_batch(batch)
                remaining -= n
                offset += n

    return {
        "csv_path": str(csv_path),
        "arrow_path": str(arrow_path),
        "rows": num_rows,
        "columns": 15,
    }


def load_extended_queries(sql_path: Path) -> list[tuple[str, str]]:
    """Parse -- Q43: ... through -- Q62: ... blocks from queries_extended.sql."""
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


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic datasets for ARM64 4.0->4.2 benchmark")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--parquet-rows", type=int, default=20_000_000)
    parser.add_argument("--ingest-rows", type=int, default=10_000_000)
    args = parser.parse_args()

    print(generate_parquet_bss(args.output_dir / "parquet_bss.parquet", args.parquet_rows))
    print(generate_parquet_nullable(args.output_dir / "parquet_nullable.parquet", args.parquet_rows))
    print(generate_csv_and_arrow(args.output_dir, args.ingest_rows))


if __name__ == "__main__":
    main()
