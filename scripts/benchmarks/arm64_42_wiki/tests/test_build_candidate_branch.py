from pathlib import Path
import subprocess

from scripts.benchmarks.arm64_42_wiki.build_candidate_branch import (
    PR_MERGE_ORDER,
    assemble_candidate_branch,
)


def _git(repo: Path, *args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()


def test_pr_merge_order_respects_topological_dependencies_and_exclusions():
    ids = [p["id"] for p in PR_MERGE_ORDER]
    assert len(ids) == 39
    assert len(set(ids)) == 39
    for forbidden in ("UP#86256", "UP#82539", "UP#84178", "FORK#37", "FORK#15", "FORK#19"):
        assert forbidden not in ids
    assert ids.index("UP#82018") < ids.index("UP#86217") < ids.index("UP#86218") < ids.index("UP#86219")
    assert ids.index("UP#81383") < ids.index("UP#84932") < ids.index("UP#86251") < ids.index("UP#86253")
    assert ids.index("UP#84188") < ids.index("FORK#3")
    # FORK#4 and FORK#5 must specify cherry_pick_base to avoid dragging 400+ stale commits
    by_id = {p["id"]: p for p in PR_MERGE_ORDER}
    assert by_id["FORK#4"].get("cherry_pick_base") == "bef8fca3ff5"
    assert by_id["FORK#5"].get("cherry_pick_base") == "bef8fca3ff5"


def test_assemble_candidate_branch_uses_isolated_worktree_and_drops_conflicts(tmp_path: Path):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test User")
    _git(repo, "config", "commit.gpgsign", "false")

    (repo / "shared.txt").write_text("line1\n")
    _git(repo, "add", "shared.txt")
    _git(repo, "commit", "-m", "base")

    # Dirty file in main repo must remain untouched (proves isolated worktree!)
    (repo / "untracked_wip.txt").write_text("do-not-touch\n")

    _git(repo, "checkout", "-b", "pr-clean", "main")
    (repo / "clean.txt").write_text("ok\n")
    _git(repo, "add", "clean.txt")
    _git(repo, "commit", "-m", "clean pr")

    _git(repo, "checkout", "-b", "pr-c1", "main")
    (repo / "shared.txt").write_text("change-one\n")
    _git(repo, "add", "shared.txt")
    _git(repo, "commit", "-m", "conflict 1")

    _git(repo, "checkout", "-b", "pr-c2", "main")
    (repo / "shared.txt").write_text("change-two\n")
    _git(repo, "add", "shared.txt")
    _git(repo, "commit", "-m", "conflict 2")

    _git(repo, "checkout", "main")
    manifest = assemble_candidate_branch(
        repo_dir=repo,
        base_ref="main",
        target_branch="perf/test-candidate",
        pr_specs=[
            {"id": "PR#1", "ref": "pr-clean"},
            {"id": "PR#2", "ref": "pr-c1"},
            {"id": "PR#3", "ref": "pr-c2"},
        ],
        policy="drop-and-document",
    )

    assert [p["id"] for p in manifest["merged_prs"]] == ["PR#1", "PR#2"]
    assert [p["id"] for p in manifest["excluded_prs"]] == ["PR#3"]
    # Main repo stayed on main and kept untracked WIP intact
    assert _git(repo, "branch", "--show-current") == "main"
    assert (repo / "untracked_wip.txt").read_text() == "do-not-touch\n"
    assert _git(repo, "rev-parse", "perf/test-candidate") == manifest["head_sha"]
