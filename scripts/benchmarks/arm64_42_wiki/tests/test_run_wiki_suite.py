from pathlib import Path
import pytest

from scripts.benchmarks.arm64_42_wiki.run_wiki_suite import (
    apply_be_cache_config,
    build_parquet_ext_queries,
    parse_pk_compaction_logs,
    run_sql_suite,
    should_run_arrow_preview,
    validate_hits_row_count,
)


def test_uncached_pass_drops_caches_before_every_query_run1_and_cached_does_not():
    drops: list[int] = []
    fake_exec = lambda sql: (0.123, 10, "abc123")
    res_a = run_sql_suite(
        fake_exec,
        [("Q0", "SELECT 1"), ("Q1", "SELECT 2")],
        "uncached",
        lambda: drops.append(1),
    )
    assert len(drops) == 2
    assert set(res_a["results"]["Q0"].keys()) >= {"cold_s", "hot1_s", "hot2_s", "hot_min_s", "rows", "result_hash"}

    drops.clear()
    res_b = run_sql_suite(
        fake_exec,
        [("Q0", "SELECT 1"), ("Q1", "SELECT 2")],
        "cached",
        lambda: drops.append(1),
    )
    assert len(drops) == 0
    assert set(res_b["results"]["Q0"].keys()) >= {"warmup_s", "hot1_s", "hot2_s", "hot_min_s", "rows", "result_hash"}


def test_run_sql_suite_rejects_result_hash_divergence():
    calls = iter([(0.1, 1, "hash_a"), (0.1, 1, "hash_b"), (0.1, 1, "hash_b")])
    with pytest.raises(RuntimeError, match="digest mismatch"):
        run_sql_suite(lambda _sql: next(calls), [("Q0", "SELECT 1")], "cached", lambda: None)


def test_validate_hits_row_count_rejects_wrong_count():
    validate_hits_row_count(99_997_497)
    with pytest.raises(ValueError, match="99997497"):
        validate_hits_row_count(1000)


def test_should_run_arrow_preview_skips_4_0_and_4_1():
    assert not should_run_arrow_preview("4.0.18")
    assert not should_run_arrow_preview("4.1.8")
    assert should_run_arrow_preview("head-unpatched")
    assert should_run_arrow_preview("head-4.2-candidate")


def test_parse_pk_compaction_logs_handles_window_offset_and_empty(tmp_path: Path):
    log = tmp_path / "be.INFO"
    line1 = "I1209 10:00:01 persistent_index.cpp:5021] PersistentIndex background compact l2 : old cost: 999000000\n"
    line2 = "I1209 10:00:05 persistent_index.cpp:5021] PersistentIndex background compact l2 : new cost: 2500000000\n"
    log.write_text(line1 + line2)
    # Slice from after line1 so old events are excluded
    parsed = parse_pk_compaction_logs(log.read_text()[len(line1):])
    assert parsed["events"] == 1
    assert parsed["total_ms"] == pytest.approx(2500.0)
    assert parse_pk_compaction_logs("") == {"events": 0, "total_ms": 0.0, "durations_ms": []}


def test_apply_be_cache_config_toggles_pass_a_and_pass_b(tmp_path: Path):
    conf = tmp_path / "be.conf"
    conf.write_text("mem_limit = 85%\ndisable_storage_page_cache = false\ndatacache_enable = true\n")
    apply_be_cache_config(conf, "uncached")
    txt_a = conf.read_text()
    assert "disable_storage_page_cache = true" in txt_a
    assert "datacache_enable = false" in txt_a
    apply_be_cache_config(conf, "cached")
    txt_b = conf.read_text()
    assert "disable_storage_page_cache = false" in txt_b
    assert "datacache_enable = true" in txt_b


def test_build_parquet_ext_queries_includes_p1_and_p2():
    qs = build_parquet_ext_queries("s3://clickbench/wiki_ext", {"aws.s3.endpoint": "http://127.0.0.1:9000"})
    names = [q[0] for q in qs]
    assert names == ["P1", "P2"]
    assert "parquet_bss.parquet" in qs[0][1]
    assert "parquet_nullable.parquet" in qs[1][1]
