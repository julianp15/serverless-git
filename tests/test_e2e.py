"""End to end: real `git` pushing to and cloning from s3l:// on the local backend.
The fixture makes pieces tiny (300 bytes), so every push is split into many
pieces that are verified separately."""

import subprocess

import pytest

from tests.conftest import run

URL = "s3l://test-bucket/team/demo"


def commit(repo, name, text):
    (repo / name).write_text(text)
    run(repo, "git", "add", name)
    run(repo, "git", "commit", "-q", "-m", "add " + name)
    return run(repo, "git", "rev-parse", "HEAD")


def new_repo(path):
    path.mkdir()
    run(path, "git", "init", "-q", "-b", "main")
    return path


def test_push_clone_push_fetch(tmp_path, git_env):
    a = new_repo(tmp_path / "a")
    commit(a, "hello.txt", "hello\n" * 200)
    head1 = commit(a, "world.txt", "world\n" * 200)
    run(a, "git", "remote", "add", "origin", URL)
    run(a, "git", "push", "-q", "origin", "main")

    run(tmp_path, "git", "clone", "-q", URL, "b")
    b = tmp_path / "b"
    assert run(b, "git", "rev-parse", "HEAD") == head1
    assert (b / "hello.txt").read_text() == "hello\n" * 200
    assert run(b, "git", "symbolic-ref", "HEAD") == "refs/heads/main"
    run(b, "git", "fsck", "--strict")

    head2 = commit(b, "more.txt", "more\n")
    run(b, "git", "push", "-q", "origin", "main")
    run(a, "git", "pull", "-q", "--ff-only", "origin", "main")
    assert run(a, "git", "rev-parse", "HEAD") == head2

    run(a, "git", "checkout", "-q", "-b", "feature")
    commit(a, "f.txt", "f\n")
    run(a, "git", "push", "-q", "origin", "feature")
    out = run(b, "git", "ls-remote", "origin")
    assert "refs/heads/feature" in out and "refs/heads/main" in out


def test_non_fast_forward_push_rejected(tmp_path, git_env):
    a = new_repo(tmp_path / "a")
    commit(a, "x.txt", "1\n")
    run(a, "git", "remote", "add", "origin", URL)
    run(a, "git", "push", "-q", "origin", "main")
    run(tmp_path, "git", "clone", "-q", URL, "b")
    b = tmp_path / "b"

    commit(a, "a.txt", "from a\n")
    run(a, "git", "push", "-q", "origin", "main")
    commit(b, "b.txt", "from b\n")
    incoming = tmp_path / "buckets" / "test-bucket" / "incoming" / "team" / "demo"
    uploads_before = len(list(incoming.iterdir()))
    with pytest.raises(subprocess.CalledProcessError) as exc:
        run(b, "git", "push", "-q", "origin", "main")
    assert "fetch first" in exc.value.stderr
    # refused on the client before uploading anything
    assert len(list(incoming.iterdir())) == uploads_before

    run(b, "git", "pull", "-q", "--rebase", "origin", "main")
    pushed = subprocess.run(["git", "push", "origin", "main"], cwd=b, check=True,
                            stderr=subprocess.PIPE, text=True).stderr
    assert "1 new commit)" in pushed  # only the rebased commit, not the whole history
    assert run(b, "git", "rev-parse", "HEAD") == run(b, "git", "ls-remote", "origin", "main").split()[0]


def test_multi_branch_push_is_all_or_nothing(tmp_path, git_env):
    a = new_repo(tmp_path / "a")
    commit(a, "x.txt", "1\n")
    run(a, "git", "remote", "add", "origin", URL)
    run(a, "git", "push", "-q", "origin", "main")
    run(tmp_path, "git", "clone", "-q", URL, "b")
    b = tmp_path / "b"
    commit(a, "y.txt", "2\n")
    run(a, "git", "push", "-q", "origin", "main")

    # b: main is now behind (non-fast-forward), plus a brand-new branch
    commit(b, "z.txt", "3\n")
    run(b, "git", "branch", "topic")
    with pytest.raises(subprocess.CalledProcessError):
        run(b, "git", "push", "-q", "origin", "main", "topic")
    assert "refs/heads/topic" not in run(b, "git", "ls-remote", "origin")

    run(b, "git", "pull", "-q", "--rebase", "origin", "main")
    run(b, "git", "branch", "-f", "topic", "main")
    run(b, "git", "push", "-q", "origin", "main", "topic")
    refs = run(b, "git", "ls-remote", "origin")
    assert "refs/heads/topic" in refs and "refs/heads/main" in refs


def test_clone_and_fetch_after_compaction(tmp_path, git_env, monkeypatch):
    monkeypatch.setenv("S3L_COMPACT_MIN_PACKS", "6")  # read by the helper subprocess
    a = new_repo(tmp_path / "a")
    run(a, "git", "remote", "add", "origin", URL)
    commit(a, "f0.txt", "0\n")
    run(a, "git", "push", "-q", "origin", "main")
    run(tmp_path, "git", "clone", "-q", URL, "b")  # b has seen the first packs
    for i in range(1, 5):
        commit(a, "f%d.txt" % i, "%d\n" % i)
        run(a, "git", "push", "-q", "origin", "main")

    from s3l.repo import read_packs
    from s3l.storage import LocalStorage

    store = LocalStorage(str(tmp_path / "buckets" / "test-bucket"))
    packs = read_packs(store, "team/demo")[0]["packs"]
    assert len(packs) < 10 and any(len(p["contains"]) > 1 for p in packs), packs

    b = tmp_path / "b"
    run(b, "git", "pull", "-q", "--ff-only", "origin", "main")
    assert run(b, "git", "rev-parse", "HEAD") == run(a, "git", "rev-parse", "HEAD")
    run(tmp_path, "git", "clone", "-q", URL, "c")
    assert (tmp_path / "c" / "f4.txt").read_text() == "4\n"
    run(tmp_path / "c", "git", "fsck", "--strict")
