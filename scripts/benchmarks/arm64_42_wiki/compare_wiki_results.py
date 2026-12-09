"""Regression gate and corporate wiki report generator for ARM64 4.0.18 -> 4.2 benchmarks."""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path

VARIANTS = ["4.0.18", "4.1.8", "head-unpatched", "head-4.2-candidate"]
SQL_SUITES = [
    ("suite1_native", "Suite 1: ClickBench Native OLAP"),
    ("suite2_parquet", "Suite 2: ClickBench Parquet + Extensions"),
    ("suite3_extended", "Suite 3: Extended SQL (Q43-Q62)"),
]


def compute_pagecache_speedup(uncached_hot_s: float, cached_hot_s: float) -> float:
    if uncached_hot_s <= 0.0 or cached_hot_s <= 0.0:
        return 0.0
    return uncached_hot_s / cached_hot_s


def geometric_mean(values: list[float]) -> float:
    positive = [v for v in values if v > 0.0]
    if not positive:
        return 0.0
    return math.exp(sum(math.log(v) for v in positive) / len(positive))


def evaluate_regression_gate(
    base_results: dict[str, dict],
    cand_results: dict[str, dict],
    rel_threshold: float = 0.03,
    abs_ms_threshold: float = 10.0,
    cold_warn_threshold: float = 0.10,
) -> dict:
    """Gate automated bisect on Hot latency (>3% AND >10ms); flag Cold >10% as informational."""
    hot_regressions: list[dict] = []
    cold_warnings: list[dict] = []

    for qname, base_q in sorted(base_results.items()):
        cand_q = cand_results.get(qname)
        if not cand_q:
            continue

        b_hot = float(base_q.get("hot_min_s", 0.0))
        c_hot = float(cand_q.get("hot_min_s", 0.0))
        if b_hot > 0.0 and c_hot > b_hot:
            delta_ms = (c_hot - b_hot) * 1000.0
            rel_delta = (c_hot - b_hot) / b_hot
            if rel_delta > rel_threshold and delta_ms > abs_ms_threshold:
                hot_regressions.append(
                    {
                        "query": qname,
                        "base_hot_s": b_hot,
                        "cand_hot_s": c_hot,
                        "delta_ms": round(delta_ms, 2),
                        "rel_pct": round(rel_delta * 100.0, 2),
                    }
                )

        b_cold = float(base_q.get("cold_s", 0.0))
        c_cold = float(cand_q.get("cold_s", 0.0))
        if b_cold > 0.0 and c_cold > b_cold:
            rel_cold = (c_cold - b_cold) / b_cold
            if rel_cold > cold_warn_threshold:
                cold_warnings.append(
                    {
                        "query": qname,
                        "base_cold_s": b_cold,
                        "cand_cold_s": c_cold,
                        "rel_pct": round(rel_cold * 100.0, 2),
                    }
                )

    return {"hot_regressions": hot_regressions, "cold_warnings": cold_warnings}


def _load_json(path: Path) -> dict | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def generate_wiki_report(results_root: Path) -> tuple[Path, Path, int]:
    """Generate summary/progression_summary.md and summary/all_metrics.csv; return total Hot regressions."""
    summary_dir = results_root / "summary"
    summary_dir.mkdir(parents=True, exist_ok=True)
    md_path = summary_dir / "progression_summary.md"
    csv_path = summary_dir / "all_metrics.csv"

    md_lines: list[str] = [
        "# ARM64 StarRocks Performance Progression: 4.0.18 → 4.1.8 → HEAD → 4.2 Candidate",
        "",
    ]
    csv_rows: list[list] = [
        ["suite", "variant", "query", "cold_s", "hot_uncached_s", "hot_cached_s", "pagecache_speedup"]
    ]
    total_hot_regressions = 0

    for suite_key, suite_title in SQL_SUITES:
        any_present = any((results_root / v / f"{suite_key}_uncached.json").exists() for v in VARIANTS)
        if not any_present:
            continue

        md_lines.append(f"## {suite_title}")
        md_lines.append("")
        md_lines.append(
            "| Variant | Cold Total (s) | Hot Uncached Total (s) | Hot Uncached GeoMean (s) | Hot Cached Total (s) | Hot Cached GeoMean (s) | PageCache Speedup |"
        )
        md_lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")

        per_variant_uncached: dict[str, dict] = {}
        per_variant_cached: dict[str, dict] = {}
        expected_keys: set[str] | None = None

        for variant in VARIANTS:
            unc = _load_json(results_root / variant / f"{suite_key}_uncached.json")
            cac = _load_json(results_root / variant / f"{suite_key}_cached.json")
            if not unc:
                continue
            unc_res = unc.get("results", {})
            cac_res = cac.get("results", {}) if cac else {}
            if expected_keys is None:
                expected_keys = set(unc_res.keys())
            elif set(unc_res.keys()) != expected_keys:
                raise ValueError(f"Query set mismatch in {suite_key} for {variant}")

            per_variant_uncached[variant] = unc_res
            if cac_res:
                per_variant_cached[variant] = cac_res

            cold_vals = [float(v.get("cold_s", 0.0)) for v in unc_res.values()]
            hot_unc_vals = [float(v.get("hot_min_s", 0.0)) for v in unc_res.values()]
            hot_cac_vals = [float(v.get("hot_min_s", 0.0)) for v in cac_res.values()]

            cold_tot = sum(cold_vals)
            hot_unc_tot = sum(hot_unc_vals)
            hot_unc_gm = geometric_mean(hot_unc_vals)
            hot_cac_tot = sum(hot_cac_vals) if hot_cac_vals else 0.0
            hot_cac_gm = geometric_mean(hot_cac_vals) if hot_cac_vals else 0.0
            pc_speedup = compute_pagecache_speedup(hot_unc_tot, hot_cac_tot) if hot_cac_tot > 0 else 0.0

            md_lines.append(
                f"| `{variant}` | {cold_tot:.3f} | {hot_unc_tot:.3f} | {hot_unc_gm:.4f} | "
                f"{hot_cac_tot:.3f} | {hot_cac_gm:.4f} | {pc_speedup:.2f}x |"
            )

            for qname, uq in sorted(unc_res.items()):
                cq = cac_res.get(qname, {})
                u_hot = float(uq.get("hot_min_s", 0.0))
                c_hot = float(cq.get("hot_min_s", 0.0))
                csv_rows.append(
                    [
                        suite_key,
                        variant,
                        qname,
                        uq.get("cold_s", ""),
                        u_hot,
                        c_hot if cq else "",
                        round(compute_pagecache_speedup(u_hot, c_hot), 4) if cq else "",
                    ]
                )

        # Gate BOTH Pass A (Uncached) and Pass B (Cached)
        for label, bucket in [("Uncached", per_variant_uncached), ("Cached", per_variant_cached)]:
            if "head-unpatched" in bucket and "head-4.2-candidate" in bucket:
                gate = evaluate_regression_gate(bucket["head-unpatched"], bucket["head-4.2-candidate"])
                total_hot_regressions += len(gate["hot_regressions"])
                md_lines.append("")
                md_lines.append(
                    f"**Regression Gate ({label}, `head-unpatched` → `head-4.2-candidate`):** "
                    f"{len(gate['hot_regressions'])} Hot regressions (>3% & >10ms), "
                    f"{len(gate['cold_warnings'])} Cold warnings (>10%)."
                )
                for reg in gate["hot_regressions"]:
                    md_lines.append(
                        f"- REGRESSION ({label}) `{reg['query']}`: {reg['base_hot_s']:.4f}s → {reg['cand_hot_s']:.4f}s (+{reg['delta_ms']}ms / +{reg['rel_pct']}%)"
                    )
                for warn in gate["cold_warnings"]:
                    md_lines.append(
                        f"- Cold Warning ({label}) `{warn['query']}`: {warn['base_cold_s']:.4f}s → {warn['cand_cold_s']:.4f}s (+{warn['rel_pct']}%)"
                    )
        md_lines.append("")

    # Suite 4A: Multi-Byte CSV Stream Load
    if any((results_root / v / "suite4a_csv_multibyte.json").exists() for v in VARIANTS):
        md_lines.extend(["## Suite 4A: Multi-Byte CSV Stream Load", "", "| Variant | Best Wall (s) | Rows/s | MB/s |", "| :--- | ---: | ---: | ---: |"])
        for v in VARIANTS:
            d = _load_json(results_root / v / "suite4a_csv_multibyte.json")
            if d and d.get("runs"):
                best = min(d["runs"], key=lambda r: r["wall_s"])
                md_lines.append(f"| `{v}` | {best['wall_s']:.2f} | {best['rows_per_sec']:.0f} | {best['mb_per_sec']:.1f} |")
        md_lines.append("")

    # Suite 4B: Primary Key 80M Bulk Load, Compaction & Point Lookups
    if any((results_root / v / "suite4b_pk.json").exists() for v in VARIANTS):
        md_lines.extend(["## Suite 4B: Primary Key Bulk Load, Compaction & Point Lookups", "", "| Variant | 80M Load (rows/s) | PK Index (GB) | Compaction (ms) | Lookup p99 (ms) |", "| :--- | ---: | ---: | ---: | ---: |"])
        for v in VARIANTS:
            d = _load_json(results_root / v / "suite4b_pk.json")
            if d:
                gb = d.get("pk_index_bytes", 0) / (1024**3)
                md_lines.append(f"| `{v}` | {d.get('bulk_load_rows_per_sec', 0):.0f} | {gb:.2f} | {d.get('compaction_total_ms', 0):.1f} | {d.get('lookup_p99_ms', 0):.2f} |")
        md_lines.append("")

    # Suite 5: Arrow IPC Stream Load Technology Preview
    if any((results_root / v / "suite5_arrow_preview.json").exists() for v in VARIANTS):
        md_lines.extend(["## Suite 5: Apache Arrow IPC Stream Load (4.2 Technology Preview)", "", "| Variant | Best Wall (s) | Rows/s | MB/s |", "| :--- | ---: | ---: | ---: |"])
        for v in VARIANTS:
            d = _load_json(results_root / v / "suite5_arrow_preview.json")
            if d and d.get("runs"):
                best = min(d["runs"], key=lambda r: r["wall_s"])
                md_lines.append(f"| `{v}` | {best['wall_s']:.2f} | {best['rows_per_sec']:.0f} | {best['mb_per_sec']:.1f} |")
        md_lines.append("")

    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(csv_rows)

    return md_path, csv_path, total_hot_regressions


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare ARM64 4.0->4.2 benchmark results and emit wiki report")
    parser.add_argument("--results-dir", type=Path, required=True)
    args = parser.parse_args()
    md_path, csv_path, hot_regs = generate_wiki_report(args.results_dir)
    print(f"Wrote {md_path} and {csv_path} (hot_regressions={hot_regs})")
    if hot_regs > 0:
        sys.exit(2)


if __name__ == "__main__":
    main()
