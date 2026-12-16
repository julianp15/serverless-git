import os
import subprocess
import sys

import pytest

BIN_DIR = os.path.dirname(sys.executable)  # .venv/bin, where git-remote-s3l is installed


def isolated_git_env(tmp_path):
    """A throwaway git config, so the user's own config is never touched."""
    gitconfig = tmp_path / "gitconfig"
    gitconfig.write_text("[user]\n\tname = Test\n\temail = test@example.com\n")
    return {"GIT_CONFIG_GLOBAL": str(gitconfig), "GIT_CONFIG_NOSYSTEM": "1"}


@pytest.fixture
def git_env(tmp_path, monkeypatch):
    """Local storage backend, in-process push pipeline, tiny pieces and parts
    so even small test pushes get split into many pieces."""
    env = {
        "PATH": BIN_DIR + os.pathsep + os.environ["PATH"],
        "S3L_LOCAL_ROOT": str(tmp_path / "buckets"),
        "S3L_PUSH_RUNNER": "local",
        "S3L_PIECE_SIZE": "300",
        "S3L_PART_SIZE": "1000",
        **isolated_git_env(tmp_path),
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return env


def run(cwd, *args, env=None):
    return subprocess.run(
        list(args), cwd=cwd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        env=env,
    ).stdout.strip()


def make_history(path, n, env):
    """A real git repo with ``n`` commits that each change a file. Returns shas, oldest first."""
    path.mkdir()
    full = {**os.environ, **env}
    run(path, "git", "init", "-q", "-b", "main", env=full)
    shas = []
    for i in range(n):
        (path / "f.txt").write_text("\n".join(str(x) for x in range(i * 50)) + "\n")
        run(path, "git", "add", "f.txt", env=full)
        run(path, "git", "commit", "-q", "--allow-empty", "-m", "c%d" % i, env=full)
        shas.append(run(path, "git", "rev-parse", "HEAD", env=full))
    return shas


def build_push(repo_dir, storage, repo, push_id, news, have=(), piece_size=300, env=None):
    """Do the client half of a push (what git-remote-s3l does) against ``storage``."""
    from s3l import helper

    old = os.getcwd()
    saved = {k: os.environ.get(k) for k in (env or {})}
    os.environ.update(env or {})
    os.chdir(repo_dir)
    try:
        h = helper.Helper.__new__(helper.Helper)
        h.repo, h.storage = repo, storage
        helper.PIECE_SIZE = piece_size
        return h._upload(push_id, list(news), list(have))
    finally:
        os.chdir(old)
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
