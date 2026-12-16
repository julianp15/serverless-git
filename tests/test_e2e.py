"""End to end: real `git` pushing to and cloning from s3l:// on the local backend."""

import subprocess

import pytest

from tests.conftest import run

URL = "s3l://test-bucket/team/demo"


def commit(repo, name, text):
    (repo / name).write_text(text)
    run(repo, "git", "add", name)
    run(repo, "git", "commit", "-q", "-m", "add " + name)
    return run(repo, "git", "rev-parse", "HEAD")


def test_push_clone_push_fetch(tmp_path, git_env):
    a = tmp_path / "a"
    a.mkdir()
    run(a, "git", "init", "-q", "-b", "main")
    commit(a, "hello.txt", "hello\n")
    head1 = commit(a, "world.txt", "world\n")
    run(a, "git", "remote", "add", "origin", URL)
    run(a, "git", "push", "-q", "origin", "main")

    # clone it back
    run(tmp_path, "git", "clone", "-q", URL, "b")
    b = tmp_path / "b"
    assert run(b, "git", "rev-parse", "HEAD") == head1
    assert (b / "hello.txt").read_text() == "hello\n"
    assert run(b, "git", "symbolic-ref", "HEAD") == "refs/heads/main"

    # push more from the clone (incremental pack), fetch into the original
    head2 = commit(b, "more.txt", "more\n")
    run(b, "git", "push", "-q", "origin", "main")
    run(a, "git", "pull", "-q", "--ff-only", "origin", "main")
    assert run(a, "git", "rev-parse", "HEAD") == head2

    # a new branch
    run(a, "git", "checkout", "-q", "-b", "feature")
    commit(a, "f.txt", "f\n")
    run(a, "git", "push", "-q", "origin", "feature")
    out = run(b, "git", "ls-remote", "origin")
    assert "refs/heads/feature" in out and "refs/heads/main" in out


def test_non_fast_forward_push_rejected(tmp_path, git_env):
    a = tmp_path / "a"
    a.mkdir()
    run(a, "git", "init", "-q", "-b", "main")
    commit(a, "x.txt", "1\n")
    run(a, "git", "remote", "add", "origin", URL)
    run(a, "git", "push", "-q", "origin", "main")
    run(tmp_path, "git", "clone", "-q", URL, "b")
    b = tmp_path / "b"

    # a and b both commit on top of the same base; a pushes first
    commit(a, "a.txt", "from a\n")
    run(a, "git", "push", "-q", "origin", "main")
    commit(b, "b.txt", "from b\n")

    with pytest.raises(subprocess.CalledProcessError) as exc:
        run(b, "git", "push", "-q", "origin", "main")
    assert "rejected" in exc.value.stderr or "error" in exc.value.stderr

    # after pulling (rebase), the push goes through
    run(b, "git", "pull", "-q", "--rebase", "origin", "main")
    run(b, "git", "push", "-q", "origin", "main")
    assert run(b, "git", "rev-parse", "HEAD") == run(b, "git", "ls-remote", "origin", "main").split()[0]
