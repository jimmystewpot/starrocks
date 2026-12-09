from pathlib import Path
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
from scripts.benchmarks.arm64_42_wiki.gen_datasets import (
    generate_csv_and_arrow,
    generate_parquet_bss,
    generate_parquet_nullable,
    load_extended_queries,
)

SQL_PATH = Path(__file__).resolve().parents[1] / "queries_extended.sql"


def test_generate_parquet_bss_uses_byte_stream_split(tmp_path: Path):
    out = tmp_path / "parquet_bss.parquet"
    meta = generate_parquet_bss(out, num_rows=1000)
    assert meta["rows"] == 1000
    pf = pq.ParquetFile(out)
    assert pf.metadata.num_rows == 1000
    assert pf.metadata.num_columns == 8
    rg = pf.metadata.row_group(0)
    assert any("BYTE_STREAM_SPLIT" in str(rg.column(i).encodings) for i in range(rg.num_columns))


def test_generate_parquet_nullable_has_expected_null_density(tmp_path: Path):
    out = tmp_path / "parquet_nullable.parquet"
    generate_parquet_nullable(out, num_rows=2000)
    tbl = pq.read_table(out)
    assert tbl.num_rows == 2000
    for col in tbl.columns:
        ratio = col.null_count / tbl.num_rows
        assert 0.10 <= ratio <= 0.55


def test_generate_csv_and_arrow_match_row_counts_and_delimiters(tmp_path: Path):
    res = generate_csv_and_arrow(tmp_path, num_rows=500)
    csv_text = Path(res["csv_path"]).read_text()
    rows = [r for r in csv_text.split("@@\n") if r]
    assert len(rows) == 500
    assert len(rows[0].split("||")) == 15
    with open(res["arrow_path"], "rb") as f:
        reader = ipc.open_stream(f)
        tbl = reader.read_all()
    assert tbl.num_rows == 500
    assert tbl.num_columns == 15


def test_extended_sql_uses_char_length_and_has_ingestion_and_pk_ddls():
    text = SQL_PATH.read_text(encoding="utf-8")
    assert "UTF8_LENGTH" not in text
    assert "CHAR_LENGTH(Title)" in text
    for tbl in ("hits_csv_multibyte", "hits_arrow_preview", "hits_pk"):
        assert f"CREATE TABLE IF NOT EXISTS {tbl}" in text
    assert "watch_id BIGINT" in text  # lowercase snake_case matching Arrow IPC columns
    queries = load_extended_queries(SQL_PATH)
    names = [q[0] for q in queries]
    assert names[0] == "Q43" and names[-1] == "Q62" and len(names) == 20
