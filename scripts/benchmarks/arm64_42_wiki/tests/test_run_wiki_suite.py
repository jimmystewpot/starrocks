import pytest

from scripts.benchmarks.arm64_42_wiki.run_wiki_suite import (
    parse_pk_compaction_logs,
    run_sql_suite,
    should_run_arrow_preview,
    validate_hits_row_count,
)


def test_uncached_pass_drops_caches_before_every_query_run1_and_cached_does_not():
    drops: list[int] = []
    fake_exec = lambda sql: (0.123, 10)
    res_a = run_sql_suite(
        fake_exec,
        [("Q0", "SELECT 1"), ("Q1", "SELECT 2")],
        "uncached",
        lambda: drops.append(1),
    )
    assert len(drops) == 2
    assert set(res_a["results"]["Q0"].keys()) >= {"cold_s", "hot1_s", "hot2_s", "hot_min_s", "rows"}

    drops.clear()
    res_b = run_sql_suite(
        fake_exec,
        [("Q0", "SELECT 1"), ("Q1", "SELECT 2")],
        "cached",
        lambda: drops.append(1),
    )
    assert len(drops) == 0
    assert set(res_b["results"]["Q0"].keys()) >= {"warmup_s", "hot1_s", "hot2_s", "hot_min_s", "rows"}


def test_run_sql_suite_raises_on_query_error():
    def failing_exec(_sql: str):
        raise RuntimeError("SQL error")

    with pytest.raises(RuntimeError):
        run_sql_suite(failing_exec, [("Q0", "SELECT bad")], "uncached", lambda: None)


def test_validate_hits_row_count_rejects_wrong_count():
    validate_hits_row_count(99_997_497)
    with pytest.raises(ValueError, match="99997497"):
        validate_hits_row_count(1000)


def test_should_run_arrow_preview_skips_4_0_and_4_1():
    assert not should_run_arrow_preview("4.0.18")
    assert not should_run_arrow_preview("4.1.8")
    assert should_run_arrow_preview("head-unpatched")
    assert should_run_arrow_preview("head-4.2-candidate")


def test_parse_pk_compaction_logs_handles_multiple_and_empty():
    sample = (
        "I1209 10:00:01 persistent_index.cpp:5021] PersistentIndex background compact l2 : foo cost: 1500000000\n"
        "I1209 10:00:05 persistent_index.cpp:5021] PersistentIndex background compact l2 : bar cost: 2500000000\n"
    )
    parsed = parse_pk_compaction_logs(sample)
    assert parsed["events"] == 2
    assert parsed["total_ms"] == pytest.approx(4000.0)
    assert parsed["durations_ms"] == pytest.approx([1500.0, 2500.0])
    assert parse_pk_compaction_logs("") == {"events": 0, "total_ms": 0.0, "durations_ms": []}
