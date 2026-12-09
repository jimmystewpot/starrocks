"""Topological 39-PR integration branch builder for perf/4.2-wiki-candidate."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

PR_MERGE_ORDER: list[dict[str, str]] = [
    # Cluster 1: String length / offset_string_cmp / LIKE stack
    {"id": "UP#82018", "ref": "origin/perf/simd-count-zero-mask-strlen", "wave": "strings"},
    {"id": "UP#86217", "ref": "origin/perf/offset-string-cmp-base", "wave": "strings"},
    {"id": "UP#86218", "ref": "origin/perf/offset-string-cmp-simd", "wave": "strings"},
    {"id": "UP#86219", "ref": "origin/simd_string_predicate_storage", "wave": "strings"},
    {"id": "UP#82006", "ref": "origin/perf/simd-substring-search", "wave": "strings"},
    {"id": "UP#86254", "ref": "origin/perf/simd-trim", "wave": "strings"},
    {"id": "UP#82029", "ref": "origin/perf/regexp-replace", "wave": "strings"},
    # FORK#4 and FORK#5 descend from bef8fca3ff5 (perf/arm64-aggregate-rc); cherry-pick ONLY their commits!
    {"id": "FORK#4", "ref": "origin/perf/split-part-substring-index", "wave": "strings", "cherry_pick_base": "bef8fca3ff5"},
    {"id": "FORK#5", "ref": "origin/perf/string-replace", "wave": "strings", "cherry_pick_base": "bef8fca3ff5"},
    # Cluster 2: PersistentIndex / BloomFilter / memequal stack
    {"id": "UP#81383", "ref": "origin/neon-memequal-padded", "wave": "pk"},
    {"id": "UP#84932", "ref": "origin/consolidate_split_block_bloom_filter", "wave": "pk"},
    {"id": "UP#86251", "ref": "origin/arm64_neon_swisstable_evaluation", "wave": "pk"},
    {"id": "UP#86253", "ref": "origin/optimize_persistent_index_shard", "wave": "pk"},
    {"id": "UP#86245", "ref": "origin/tablet_compaction_cpu_profiling", "wave": "pk"},
    # Cluster 3: SIMD filter / selector / radix sort
    {"id": "UP#81482", "ref": "origin/fix/x86-avx2-mulselector-filter-bugs", "wave": "simd"},
    {"id": "UP#81467", "ref": "origin/feat/arm-neon-filter-selector", "wave": "simd"},
    {"id": "UP#82085", "ref": "origin/feat/arm-filter-neon-sve2", "wave": "simd"},
    {"id": "UP#81472", "ref": "origin/feat/simd-radix-sort", "wave": "simd"},
    # Cluster 4: Binary page decode / AppendWithMask / offset-only string
    {"id": "UP#84188", "ref": "origin/perf/simd-append-with-mask", "wave": "storage"},
    {"id": "FORK#3", "ref": "origin/perf/track-10a-offset-only-string", "wave": "storage"},
    {"id": "UP#80190", "ref": "origin/perf/pb1-bitshuffle-fast-path", "wave": "storage"},
    {"id": "UP#82637", "ref": "origin/perf/segment-topn-bounds-pruning", "wave": "storage"},
    {"id": "UP#86248", "ref": "origin/arm64_neon_byte_stream_split", "wave": "storage"},
    {"id": "UP#86244", "ref": "origin/avx2_delta_decode_simd_parity", "wave": "storage"},
    {"id": "UP#86243", "ref": "origin/optimize_simd_expand_load", "wave": "storage"},
    {"id": "UP#84177", "ref": "origin/fix_rle_simd_type_safety", "wave": "storage"},
    # Cluster 5: Hashing, Agg, Joins
    {"id": "UP#82420", "ref": "origin/perf/track7-xxh3-inline-arm64-crc", "wave": "simd"},
    {"id": "UP#82007", "ref": "origin/perf/string-hash-agg-memcmp", "wave": "simd"},
    {"id": "UP#82119", "ref": "origin/fix/agg-int32-two-level-and-fixed-size-stride", "wave": "simd"},
    {"id": "UP#82543", "ref": "origin/perf/pg2-gather-prefetch", "wave": "simd"},
    # Cluster 6: Analytics sketches, Bitmaps, JSON & Thirdparty
    {"id": "UP#86246", "ref": "origin/arm64_neon_hll_and_function_helper", "wave": "strings"},
    {"id": "UP#86255", "ref": "origin/thirdparty/upgrade-streamvbyte-3.2.1", "wave": "storage"},
    {"id": "UP#81294", "ref": "origin/enhancement/upgrade_croaring_5_3_2", "wave": "strings"},
    {"id": "UP#82542", "ref": "origin/upgrade_simdjson_avx512", "wave": "strings"},
    # Cluster 7: Ingestion (CSV/Base64) & Concurrency/Locks
    {"id": "UP#86242", "ref": "origin/simd_csv_delimiter_optimization", "wave": "pk"},
    {"id": "UP#83433", "ref": "origin/fix/base64-simdutf-and-csv-varbinary", "wave": "pk"},
    {"id": "UP#83907", "ref": "origin/querystats_lock_contention", "wave": "pk"},
    {"id": "UP#86240", "ref": "origin/colocate_balancer_lock_fixes", "wave": "pk"},
    {"id": "UP#77471", "ref": "origin/feature/rg-copy-on-write-map", "wave": "pk"},
]


def _run_git(repo_dir: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=repo_dir,
        capture_output=True,
        text=True,
        check=check,
    )


def assemble_candidate_branch(
    repo_dir: Path,
    base_ref: str,
    target_branch: str,
    pr_specs: list[dict[str, str]],
    policy: str = "drop-and-document",
) -> dict:
    """Assemble target_branch in an isolated temporary worktree without touching repo_dir."""
    if policy not in ("drop-and-document", "pause-and-fix"):
        raise ValueError(f"Unsupported policy: {policy}")

    base_sha = _run_git(repo_dir, "rev-parse", base_ref).stdout.strip()
    tmp_wt = Path(tempfile.mkdtemp(prefix="sr-cand-wt-"))

    merged_prs: list[dict[str, str]] = []
    excluded_prs: list[dict[str, str]] = []

    try:
        _run_git(repo_dir, "worktree", "add", "--detach", str(tmp_wt), base_sha)
        for spec in pr_specs:
            pr_id = spec["id"]
            pr_ref = spec["ref"]
            rev = _run_git(tmp_wt, "rev-parse", pr_ref, check=False)
            if rev.returncode != 0:
                reason = f"Missing ref {pr_ref}: {rev.stderr.strip()}"
                if policy == "pause-and-fix":
                    raise RuntimeError(f"{pr_id}: {reason}")
                excluded_prs.append({"id": pr_id, "ref": pr_ref, "reason": reason})
                continue

            pr_sha = rev.stdout.strip()
            cp_base = spec.get("cherry_pick_base")
            if cp_base:
                pre_sha = _run_git(tmp_wt, "rev-parse", "HEAD").stdout.strip()
                res = _run_git(tmp_wt, "cherry-pick", f"{cp_base}..{pr_sha}", check=False)
                if res.returncode != 0:
                    _run_git(tmp_wt, "cherry-pick", "--abort", check=False)
                    _run_git(tmp_wt, "reset", "--hard", pre_sha, check=False)
                    reason = res.stderr.strip() or "Cherry-pick conflict"
                    if policy == "pause-and-fix":
                        raise RuntimeError(f"Cherry-pick conflict on {pr_id}: {reason}")
                    excluded_prs.append({"id": pr_id, "ref": pr_ref, "sha": pr_sha, "reason": reason})
                    continue
            else:
                res = _run_git(
                    tmp_wt,
                    "merge",
                    "--no-ff",
                    "--no-edit",
                    "-m",
                    f"Merge {pr_id} ({pr_ref}) into {target_branch}",
                    pr_sha,
                    check=False,
                )
                if res.returncode != 0:
                    conflict_lines = [
                        line for line in (res.stdout + "\n" + res.stderr).splitlines() if "CONFLICT" in line
                    ]
                    reason = "; ".join(conflict_lines) if conflict_lines else (res.stderr.strip() or "Merge conflict")
                    _run_git(tmp_wt, "merge", "--abort", check=False)
                    if policy == "pause-and-fix":
                        raise RuntimeError(f"Merge conflict on {pr_id} ({pr_ref}): {reason}")
                    excluded_prs.append({"id": pr_id, "ref": pr_ref, "sha": pr_sha, "reason": reason})
                    continue

            merged_prs.append(
                {
                    "id": pr_id,
                    "ref": pr_ref,
                    "sha": pr_sha,
                    "wave": spec.get("wave", "default"),
                }
            )

        head_sha = _run_git(tmp_wt, "rev-parse", "HEAD").stdout.strip()
        _run_git(repo_dir, "branch", "-f", target_branch, head_sha)
    finally:
        _run_git(repo_dir, "worktree", "remove", "--force", str(tmp_wt), check=False)
        shutil.rmtree(tmp_wt, ignore_errors=True)

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "base_ref": base_ref,
        "base_sha": base_sha,
        "target_branch": target_branch,
        "head_sha": head_sha,
        "policy": policy,
        "merged_count": len(merged_prs),
        "excluded_count": len(excluded_prs),
        "merged_prs": merged_prs,
        "excluded_prs": excluded_prs,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Assemble perf/4.2-wiki-candidate branch")
    parser.add_argument("--repo-dir", type=Path, default=Path("."))
    parser.add_argument("--base", default="upstream/main")
    parser.add_argument("--target", default="perf/4.2-wiki-candidate")
    parser.add_argument("--policy", default="drop-and-document", choices=["drop-and-document", "pause-and-fix"])
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()

    manifest = assemble_candidate_branch(
        repo_dir=args.repo_dir,
        base_ref=args.base,
        target_branch=args.target,
        pr_specs=PR_MERGE_ORDER,
        policy=args.policy,
    )
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Merged {manifest['merged_count']} PRs, excluded {manifest['excluded_count']} PRs -> {manifest['head_sha']}")


if __name__ == "__main__":
    main()
