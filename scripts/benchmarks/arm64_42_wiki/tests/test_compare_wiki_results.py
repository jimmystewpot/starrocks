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


def test_generate_wiki_report_creates_markdown_and_csv(tmp_path: Path):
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
        (vdir / "suite1_native_cached.json").write_text(
            json.dumps(
                {
                    "pass_mode": "cached",
                    "results": {
                        "Q0": {"warmup_s": 0.1 * mult, "hot1_s": 0.05 * mult, "hot2_s": 0.05 * mult, "hot_min_s": 0.05 * mult},
                        "Q1": {"warmup_s": 0.2 * mult, "hot1_s": 0.10 * mult, "hot2_s": 0.10 * mult, "hot_min_s": 0.10 * mult},
                    },
                }
            )
        )

    md_path, csv_path = generate_wiki_report(tmp_path)
    assert md_path.exists() and csv_path.exists()
    md = md_path.read_text()
    assert "4.0.18" in md and "4.1.8" in md and "head-unpatched" in md and "head-4.2-candidate" in md
    assert "PageCache Speedup" in md
    csv_lines = csv_path.read_text().splitlines()
    assert len(csv_lines) >= 9  # header + 4 variants * 2 queries
