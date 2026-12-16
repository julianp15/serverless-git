"""git-remote-s3l: a Git remote helper for ``s3l://<bucket>/<repo>`` URLs.

Git runs ``git-remote-s3l <remote-name> <url>`` and talks to it over stdin/stdout
(see ``gitremote-helpers(7)``). We implement: capabilities, list, fetch, push.

* list  -> read ref objects straight from storage
* fetch -> download packfiles not seen before, ``git index-pack`` them locally
* push  -> ``git pack-objects`` the new commits, upload the pack + commit index
           straight to storage, then ask the ref updater (Lambda) to move the ref
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import List, Tuple

from .repo import ZERO, read_head, read_refs
from .storage import Storage, storage_for_bucket
from .updater import request_updates


def log(msg: str) -> None:
    sys.stderr.write("s3l: %s\n" % msg)
    sys.stderr.flush()


def parse_url(url: str) -> Tuple[str, str]:
    if not url.startswith("s3l://"):
        raise SystemExit("s3l: url must look like s3l://bucket/repo")
    rest = url[len("s3l://") :].strip("/")
    bucket, _, repo = rest.partition("/")
    if not bucket or not repo:
        raise SystemExit("s3l: url must look like s3l://bucket/repo")
    return bucket, repo


def git(*args: str, input: bytes = None) -> bytes:
    return subprocess.run(
        ["git", *args], input=input, stdout=subprocess.PIPE, check=True
    ).stdout


def local_has(sha: str) -> bool:
    return (
        subprocess.run(
            ["git", "cat-file", "-e", sha + "^{commit}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode
        == 0
    )


class Helper:
    def __init__(self, remote: str, url: str, out=None):
        self.remote = remote
        self.url = url
        self.bucket, self.repo = parse_url(url)
        self.storage: Storage = storage_for_bucket(self.bucket)
        self.out = out or sys.stdout.buffer

    # ---- protocol plumbing -------------------------------------------------
    def write(self, text: str) -> None:
        self.out.write(text.encode())
        self.out.flush()

    def run(self, stdin) -> None:
        while True:
            line = stdin.readline()
            if not line:
                return
            line = line.decode().rstrip("\n")
            if line == "":
                return
            if line == "capabilities":
                self.write("fetch\npush\n\n")
            elif line in ("list", "list for-push"):
                self.cmd_list()
            elif line.startswith("fetch "):
                batch = [line]
                batch += self._read_batch(stdin)
                self.cmd_fetch(batch)
            elif line.startswith("push "):
                batch = [line]
                batch += self._read_batch(stdin)
                self.cmd_push(batch)
            else:
                raise SystemExit("s3l: unsupported command: %s" % line)

    @staticmethod
    def _read_batch(stdin) -> List[str]:
        lines = []
        while True:
            line = stdin.readline().decode().rstrip("\n")
            if line == "":
                return lines
            lines.append(line)

    # ---- commands ----------------------------------------------------------
    def cmd_list(self) -> None:
        refs = read_refs(self.storage, self.repo)
        for name, (sha, _) in sorted(refs.items()):
            self.write("%s %s\n" % (sha, name))
        head = read_head(self.storage, self.repo)
        if head and head in refs:
            self.write("@%s HEAD\n" % head)
        self.write("\n")

    def _state_file(self) -> str:
        git_dir = os.environ.get("GIT_DIR") or git("rev-parse", "--git-dir").decode().strip()
        d = os.path.join(git_dir, "s3l")
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, hashlib.sha1(self.url.encode()).hexdigest()[:16] + ".packs")

    def cmd_fetch(self, lines: List[str]) -> None:
        state = self._state_file()
        seen = set()
        if os.path.exists(state):
            with open(state) as f:
                seen = set(f.read().split())
        packs = [k for k in self.storage.list("%s/packs/" % self.repo) if k.endswith(".pack")]
        new = [k for k in packs if k.rsplit("/", 1)[1] not in seen]
        for key in new:
            data, _ = self.storage.get(key)
            subprocess.run(
                ["git", "index-pack", "--stdin"],
                input=data,
                stdout=subprocess.DEVNULL,
                check=True,
            )
            with open(state, "a") as f:
                f.write(key.rsplit("/", 1)[1] + "\n")
        if new:
            log("fetched %d pack(s)" % len(new))
        self.write("\n")

    def _upload(self, new: str, have: List[str]) -> None:
        """Upload everything reachable from ``new`` that the remote doesn't have."""
        revs = [new] + ["^" + h for h in have]
        graph = git("rev-list", "--parents", "--stdin", input="\n".join(revs).encode() + b"\n")
        lines = [l.split() for l in graph.decode().splitlines() if l.strip()]
        if not lines:
            return
        pack = git(
            "pack-objects", "--revs", "--stdout", "-q",
            input="\n".join(revs).encode() + b"\n",
        )
        pack_key = "%s/packs/%s.pack" % (self.repo, hashlib.sha1(pack).hexdigest())
        self.storage.put(pack_key, pack)
        # Commit index goes in AFTER the pack, so an index entry implies the objects exist.
        def put_commit(parts):
            sha, parents = parts[0], parts[1:]
            self.storage.put("%s/commits/%s" % (self.repo, sha), " ".join(parents).encode())

        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(put_commit, lines))
        log("uploaded %d commit(s), pack %d bytes" % (len(lines), len(pack)))

    def cmd_push(self, lines: List[str]) -> None:
        remote = read_refs(self.storage, self.repo)
        have = sorted({sha for sha, _ in remote.values() if local_has(sha)})
        for line in lines:
            spec = line[len("push ") :]
            force = spec.startswith("+")
            src, _, dst = spec.lstrip("+").partition(":")
            if not src:
                self.write("error %s deleting refs is not supported\n" % dst)
                continue
            try:
                new = git("rev-parse", "--verify", src + "^{commit}").decode().strip()
                if git("cat-file", "-t", src).decode().strip() != "commit":
                    raise ValueError("only refs that point at commits are supported")
                self._upload(new, have)
            except Exception as e:  # noqa: BLE001 - report to git, keep going
                self.write("error %s %s\n" % (dst, str(e).replace("\n", " ")))
                continue
            old = remote.get(dst, (ZERO, None))[0]
            result = request_updates(
                self.storage,
                self.bucket,
                self.repo,
                [{"ref": dst, "old": old, "new": new, "force": force}],
            )[0]
            if result["ok"]:
                have.append(new)
                self.write("ok %s\n" % dst)
            else:
                self.write("error %s %s\n" % (dst, result["error"]))
        self.write("\n")


def main(argv=None) -> int:
    argv = sys.argv if argv is None else argv
    if len(argv) < 3:
        sys.stderr.write("usage: git-remote-s3l <remote> <url>\n")
        return 2
    Helper(argv[1], argv[2]).run(sys.stdin.buffer)
    return 0


if __name__ == "__main__":
    sys.exit(main())
