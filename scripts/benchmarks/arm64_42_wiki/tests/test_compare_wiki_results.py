import json
from pathlib import Path
import pytest

from scripts.benchmarks.arm64_42_wiki.compare_wiki_results import (
    compute_pagecache_speedup,
    evaluate_regression_gate,
    generate_wiki_report,
)


def test_regression_gate_ignores_sub_10ms_jitter_and_gates_hot_only():
    base = {
        "Q0": {"cold_s": 0.010, "hot_min_s": 0.004},  # +25% but +1ms -> ignore
        "Q1": {"cold_s": 1.000, "hot_min_s": 1.000},  # +15% cold only -> warning only
        "Q2": {"cold_s": 1.000, "hot_min_s": 1.000},  # +5% hot (+50ms) -> regression!
    }
    cand = {
        "Q0": {"cold_s": 0.010, "hot_min_s": 0.005},
        "Q1": {"cold_s": 1.150, "hot_min_s": 1.000},
        "Q2": {"cold_s": 1.000, "hot_min_s": 1.050},
    }
    gate = evaluate_regression_gate(base, cand)
    assert [r["query"] for r in gate["hot_regressions"]] == ["Q2"]
    assert [w["query"] for w in gate["cold_warnings"]] == ["Q1"]


def test_compute_pagecache_speedup():
    assert compute_pagecache_speedup(1.0, 0.5) == pytest.approx(2.0)
    assert compute_pagecache_speedup(0.0, 0.5) == 0.0


def test_generate_wiki_report_gates_both_passes_and_includes_ingestion_and_pk(tmp_path: Path):
    for variant, mult in [
        ("4.0.18", 1.3),
        ("4.1.8", 1.1),
        ("head-unpatched", 1.0),
        ("head-4.2-candidate", 0.8),
    ]:
        vdir = tmp_path / variant
        vdir.mkdir(parents=True)
        (vdir / "suite1_native_uncached.json").write_text(
            json.dumps(
                {
                    "pass_mode": "uncached",
                    "results": {
                        "Q0": {"cold_s": 0.2 * mult, "hot1_s": 0.1 * mult, "hot2_s": 0.1 * mult, "hot_min_s": 0.1 * mult},
                        "Q1": {"cold_s": 0.4 * mult, "hot1_s": 0.2 * mult, "hot2_s": 0.2 * mult, "hot_min_s": 0.2 * mult},
                    },
                }
            )
        )
        # Inject a Cached-pass-only regression on Q1 in head-4.2-candidate!
        q1_cached = 0.25 if variant == "head-4.2-candidate" else 0.10 * mult
        (vdir / "suite1_native_cached.json").write_text(
            json.dumps(
                {
                    "pass_mode": "cached",
                    "results": {
                        "Q0": {"warmup_s": 0.1 * mult, "hot1_s": 0.05 * mult, "hot2_s": 0.05 * mult, "hot_min_s": 0.05 * mult},
                        "Q1": {"warmup_s": 0.2 * mult, "hot1_s": q1_cached, "hot2_s": q1_cached, "hot_min_s": q1_cached},
                    },
                }
            )
        )
        (vdir / "suite4a_csv_multibyte.json").write_text(
            json.dumps({"runs": [{"rows_per_sec": 500000 / mult, "mb_per_sec": 120.0 / mult, "wall_s": 20.0 * mult}]})
        )
        (vdir / "suite4b_pk.json").write_text(
            json.dumps(
                {
                    "bulk_load_rows_per_sec": 450000 / mult,
                    "pk_index_bytes": int(4_000_000_000 * mult),
                    "compaction_total_ms": 5000.0 * mult,
                    "lookup_p99_ms": 1.2 * mult,
                }
            )
        )
        if variant.startswith("head-"):
            (vdir / "suite5_arrow_preview.json").write_text(
                json.dumps({"runs": [{"rows_per_sec": 1200000 / mult, "mb_per_sec": 280.0 / mult, "wall_s": 8.3 * mult}]})
            )

    md_path, csv_path, total_hot_regs = generate_wiki_report(tmp_path)
    assert total_hot_regs == 1  # Caught the Pass B Cached regression on Q1!
    md = md_path.read_text()
    assert "Q1" in md and "Cached" in md
    assert "Suite 4A" in md and "Suite 4B" in md and "Suite 5" in md
    assert csv_path.exists()
