"""D-057: the pre-push hook refuses unpublished commits that name a data disk, in a file or a message.

`gitleaks` and `findmnt` are stubbed: the secret scan and the real mount table are not under test.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parents[1] / ".githooks" / "pre-push"
DISK = "/mnt/some.disk"
MOUNTS = f"/\n/boot/efi\n/mnt/other\n{DISK}\n{DISK}/docker/overlay"


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout.strip()


def _commit(repo: Path, text: str, message: str = "m", name: str = "f.txt") -> str:
    (repo / name).write_text(text)
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", message)
    return _git(repo, "rev-parse", "HEAD")


def _push(
    repo: Path, sha: str, *, mounts: str = MOUNTS, leaks_rc: int = 0, remote: str = "origin"
) -> int:
    """The hook's exit code for a push of `sha`; the gitleaks stub leaves `ran` beside the repo."""
    stubs = repo.parent / "stubs"
    stubs.mkdir(exist_ok=True)
    (stubs / "gitleaks").write_text(f"#!/bin/sh\ntouch '{repo.parent}/ran'\nexit {leaks_rc}\n")
    (stubs / "findmnt").write_text(f"#!/bin/sh\ncat <<'END'\n{mounts}\nEND\n")
    for stub in stubs.iterdir():
        stub.chmod(0o755)
    return subprocess.run(
        ["bash", str(HOOK), remote, "https://example.com/r"],
        cwd=repo,
        env={**os.environ, "PATH": f"{stubs}{os.pathsep}{os.environ['PATH']}"},
        input=f"refs/heads/main {sha} refs/heads/main {'0' * 40}\n",
        text=True,
        capture_output=True,
    ).returncode


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    path = tmp_path / "repo"
    path.mkdir()
    _git(path, "init", "-q")
    return path


def test_a_clean_push_passes_and_still_runs_gitleaks(repo: Path) -> None:
    """A lookalike of the disk path is no hit: the match is literal, not a regex."""
    sha = _commit(repo, "/mnt/someXdisk/x\n", message="move to /mnt/someXdisk")
    assert _push(repo, sha) == 0 and (repo.parent / "ran").exists()
    assert _push(repo, sha, leaks_rc=1) == 1


def test_an_unpublished_commit_that_named_the_disk_blocks_even_after_removal(repo: Path) -> None:
    _commit(repo, f"{DISK}/x\n")
    assert _push(repo, _commit(repo, "clean\n")) == 1


def test_a_commit_message_that_names_the_disk_blocks(repo: Path) -> None:
    _commit(repo, "a\n", message=f"move to {DISK}/x")
    assert _push(repo, _commit(repo, "b\n")) == 1


def test_a_merge_that_introduces_the_disk_blocks(repo: Path) -> None:
    """The text exists only in the merge commit, which a plain log skips."""
    first = _commit(repo, "a\n")
    branch = _git(repo, "rev-parse", "--abbrev-ref", "HEAD")
    _git(repo, "checkout", "-qb", "side", first)
    _commit(repo, "b\n", name="side.txt")
    _git(repo, "checkout", "-q", branch)
    _commit(repo, "c\n", name="main.txt")
    _git(repo, "merge", "-q", "--no-commit", "--no-ff", "side")
    assert _push(repo, _commit(repo, f"{DISK}/x\n", name="evil.txt")) == 1


def test_a_root_commit_blocks_even_with_show_root_off(repo: Path) -> None:
    _git(repo, "config", "log.showRoot", "false")
    assert _push(repo, _commit(repo, f"{DISK}/x\n")) == 1


def test_only_commits_the_remote_lacks_are_checked(repo: Path) -> None:
    """A public commit that names the disk does not block; a new one on top of it does. A push to a
    remote git does not track checks the whole history."""
    public = _commit(repo, f"{DISK}/x\n", message=f"see {DISK}")
    _git(repo, "update-ref", "refs/remotes/origin/main", public)
    clean = _commit(repo, "more\n", name="g.txt")
    assert _push(repo, clean) == 0
    assert _push(repo, clean, remote="https://example.com/r") == 1
    assert _push(repo, _commit(repo, f"{DISK}/y\n", name="h.txt")) == 1


def test_a_check_that_cannot_run_blocks(repo: Path) -> None:
    """No data disk in the mount table, or a sha git cannot read, is not a pass."""
    sha = _commit(repo, "clean\n")
    assert _push(repo, sha, mounts="/\n/boot/efi") == 1
    assert _push(repo, "1" * 40) != 0


def test_deleting_a_remote_branch_scans_nothing(repo: Path) -> None:
    _commit(repo, f"{DISK}/x\n")
    assert _push(repo, "0" * 40) == 0 and not (repo.parent / "ran").exists()


def test_a_file_path_that_holds_the_disk_blocks_even_after_removal(repo: Path) -> None:
    folder = repo / f"copy{DISK}"
    folder.mkdir(parents=True)
    _commit(repo, "a\n", name=f"copy{DISK}/f.txt")
    (folder / "f.txt").unlink()
    assert _push(repo, _commit(repo, "clean\n")) == 1


@pytest.mark.parametrize("name", ["f.txt", 'a"b', "a\tb", "a\\b", "a\nb"])
def test_a_path_from_the_repository_root_counts_as_the_disk(repo: Path, name: str) -> None:
    (repo / DISK.lstrip("/")).mkdir(parents=True)
    assert _push(repo, _commit(repo, "a\n", name=f"{DISK.lstrip('/')}/{name}")) == 1


@pytest.mark.parametrize("nested", [False, True])
def test_an_annotated_tag_whose_message_names_the_disk_blocks(repo: Path, nested: bool) -> None:
    _commit(repo, "a\n")
    _git(repo, "tag", "-am", f"built on {DISK}", "bad")
    if nested:
        _git(repo, "tag", "-am", "clean", "outer", "bad")
    _git(repo, "tag", "-am", "clean", "good")
    assert _push(repo, _git(repo, "rev-parse", "outer" if nested else "bad")) == 1
    assert _push(repo, _git(repo, "rev-parse", "good")) == 0
