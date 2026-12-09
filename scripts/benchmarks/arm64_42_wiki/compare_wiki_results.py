"""Regression gate and corporate wiki report generator for ARM64 4.0.18 -> 4.2 benchmarks."""

from __future__ import annotations

import argparse
import csv
import json
import math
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


def generate_wiki_report(results_root: Path) -> tuple[Path, Path]:
    """Generate summary/progression_summary.md and summary/all_metrics.csv."""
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
        for variant in VARIANTS:
            unc = _load_json(results_root / variant / f"{suite_key}_uncached.json")
            cac = _load_json(results_root / variant / f"{suite_key}_cached.json")
            if not unc:
                continue
            unc_res = unc.get("results", {})
            cac_res = cac.get("results", {}) if cac else {}
            per_variant_uncached[variant] = unc_res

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

        if "head-unpatched" in per_variant_uncached and "head-4.2-candidate" in per_variant_uncached:
            gate = evaluate_regression_gate(
                per_variant_uncached["head-unpatched"],
                per_variant_uncached["head-4.2-candidate"],
            )
            md_lines.append("")
            md_lines.append(
                f"**Regression Gate (`head-unpatched` → `head-4.2-candidate`):** "
                f"{len(gate['hot_regressions'])} Hot regressions (>3% & >10ms), "
                f"{len(gate['cold_warnings'])} Cold warnings (>10%)."
            )
        md_lines.append("")

    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(csv_rows)

    return md_path, csv_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare ARM64 4.0->4.2 benchmark results and emit wiki report")
    parser.add_argument("--results-dir", type=Path, required=True)
    args = parser.parse_args()
    md_path, csv_path = generate_wiki_report(args.results_dir)
    print(f"Wrote {md_path} and {csv_path}")


if __name__ == "__main__":
    main()
