import os
import subprocess
import sys

import pytest

BIN_DIR = os.path.dirname(sys.executable)  # .venv/bin, where git-remote-s3l is installed


@pytest.fixture
def git_env(tmp_path, monkeypatch):
    """Isolated environment: local storage backend, in-process ref updater,
    and a throwaway git config (the user's own config is never touched)."""
    gitconfig = tmp_path / "gitconfig"
    gitconfig.write_text("[user]\n\tname = Test\n\temail = test@example.com\n")
    env = {
        "PATH": BIN_DIR + os.pathsep + os.environ["PATH"],
        "S3L_LOCAL_ROOT": str(tmp_path / "buckets"),
        "S3L_REF_UPDATER": "local",
        "GIT_CONFIG_GLOBAL": str(gitconfig),
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return env


def run(cwd, *args):
    return subprocess.run(
        list(args), cwd=cwd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    ).stdout.strip()
