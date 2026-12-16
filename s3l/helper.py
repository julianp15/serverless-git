"""git-remote-s3l: a Git remote helper for ``s3l://<bucket>/<repo>`` URLs.

Git runs ``git-remote-s3l <remote-name> <url>`` and talks to it over stdin/stdout
(see ``gitremote-helpers(7)``). We implement: capabilities, list, fetch, push.

* list  -> one GET of <repo>/refs.json
* fetch -> read <repo>/packs.json, stream each pack we don't have to a temp
           file and ``git index-pack`` it (no pack is ever held in memory)
* push  -> all refs in one push:
           1. ``git pack-objects`` writes two packs to temp files: the new commits
              (no deltas, so the server can hash and check each one) and
              everything else (trees and blobs, fully delta-compressed);
           2. ``git index-pack`` tells us where each object starts, and we cut
              each pack into ~64 MiB pieces on object boundaries;
           3. the packs are streamed to incoming/ with S3 multipart uploads;
           4. the server pipeline verifies the pieces in parallel and moves all
              refs at once (or none).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import uuid
from typing import List, Tuple

from .pack import HEADER_SIZE, TRAILER_SIZE
from .pipeline import incoming_prefix
from .repo import ZERO, read_packs, read_state
from .storage import DEFAULT_PART_SIZE, Storage, storage_for_bucket
from .updater import run_push

PIECE_SIZE = int(os.environ.get("S3L_PIECE_SIZE", 64 * 1024 * 1024))
PART_SIZE = int(os.environ.get("S3L_PART_SIZE", DEFAULT_PART_SIZE))


def plural(n: int, word: str) -> str:
    return "%d %s%s" % (n, word, "" if n == 1 else "s")


def log(msg: str) -> None:
    sys.stderr.write("s3l: %s\n" % msg)
    sys.stderr.flush()


def parse_url(url: str) -> Tuple[str, str]:
    if not url.startswith("s3l://"):
        raise SystemExit("s3l: url must look like s3l://bucket/repo")
    rest = url[len("s3l://"):].strip("/")
    bucket, _, repo = rest.partition("/")
    if not bucket or not repo:
        raise SystemExit("s3l: url must look like s3l://bucket/repo")
    return bucket, repo


def git(*args: str, input: bytes = None) -> bytes:
    return subprocess.run(["git", *args], input=input, stdout=subprocess.PIPE, check=True).stdout


def local_has(sha: str) -> bool:
    return subprocess.run(
        ["git", "cat-file", "-e", sha + "^{commit}"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode == 0


def pack_to_file(objects: List[str], path: str, *, no_deltas: bool) -> None:
    """Run git pack-objects on a list of object lines, streaming to ``path``."""
    args = ["git", "pack-objects", "--stdout", "-q"]
    if no_deltas:
        args += ["--window=0", "--no-reuse-delta"]
    with open(path, "wb") as out:
        subprocess.run(args, input=("\n".join(objects) + "\n").encode(), stdout=out, check=True)


def plan_pieces(pack_path: str, piece_size: int) -> List[List[int]]:
    """Cut a pack into byte ranges of about ``piece_size``, each starting and
    ending exactly on object boundaries. ``git index-pack`` gives the offsets."""
    idx = pack_path[:-5] + ".idx"
    subprocess.run(["git", "index-pack", "-o", idx, pack_path], stdout=subprocess.DEVNULL, check=True)
    with open(idx, "rb") as f:
        listing = git("show-index", input=f.read()).decode()
    offsets = sorted(int(line.split()[0]) for line in listing.splitlines() if line.strip())
    end = os.path.getsize(pack_path) - TRAILER_SIZE
    if not offsets:
        return []
    cuts = [HEADER_SIZE]
    for off in offsets[1:]:
        if off - cuts[-1] >= piece_size:
            cuts.append(off)
    return [[a, b] for a, b in zip(cuts, cuts[1:] + [end])]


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
                self.cmd_fetch([line] + self._read_batch(stdin))
            elif line.startswith("push "):
                self.cmd_push([line] + self._read_batch(stdin))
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

    # ---- list --------------------------------------------------------------
    def cmd_list(self) -> None:
        state, _ = read_state(self.storage, self.repo)
        refs = state["refs"]
        for name, sha in sorted(refs.items()):
            self.write("%s %s\n" % (sha, name))
        head = state.get("head")
        if head and head in refs:
            self.write("@%s HEAD\n" % head)
        self.write("\n")

    # ---- fetch -------------------------------------------------------------
    def _state_file(self) -> str:
        import hashlib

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
        manifest, _ = read_packs(self.storage, self.repo)
        fetched = 0
        for entry in manifest["packs"]:
            names = set(entry["contains"]) | {entry["name"]}
            if set(entry["contains"]) <= seen:
                continue  # already have everything in it (e.g. a merged pack)
            with tempfile.TemporaryFile() as tmp:
                self.storage.download_file("%s/packs/%s.pack" % (self.repo, entry["name"]), tmp)
                tmp.seek(0)
                subprocess.run(["git", "index-pack", "--stdin"], stdin=tmp,
                               stdout=subprocess.DEVNULL, check=True)
            with open(state, "a") as f:
                f.write("".join(n + "\n" for n in sorted(names - seen)))
            seen |= names
            fetched += 1
        if fetched:
            log("fetched %s" % plural(fetched, "pack"))
        self.write("\n")

    # ---- push --------------------------------------------------------------
    def _upload(self, push_id: str, news: List[str], have: List[str]) -> List[dict]:
        """Write and upload the packs for everything in ``news`` the remote lacks.
        Returns the manifest's pack list."""
        revs = ("\n".join(news + ["^" + h for h in have]) + "\n").encode()
        commits = git("rev-list", "--stdin", input=revs).decode().split()
        commit_set = set(commits)
        objects = [
            line for line in git("rev-list", "--objects", "--stdin", input=revs).decode().splitlines()
            if line.strip() and line.split()[0] not in commit_set
        ]
        packs = []
        with tempfile.TemporaryDirectory() as tmp:
            for name, objs, no_deltas in (("commits.pack", commits, True), ("data.pack", objects, False)):
                if not objs:
                    continue
                path = os.path.join(tmp, name)
                pack_to_file(objs, path, no_deltas=no_deltas)
                pieces = plan_pieces(path, PIECE_SIZE)
                with open(path, "rb") as f:
                    self.storage.put_file(incoming_prefix(self.repo, push_id) + name, f, part_size=PART_SIZE)
                packs.append({"name": name, "pieces": pieces})
                log("uploaded %s: %s, %s KB, %s"
                    % (name, plural(len(objs), "object"), format(os.path.getsize(path) // 1024 or 1, ","),
                       plural(len(pieces), "piece")))
        return packs

    def cmd_push(self, lines: List[str]) -> None:
        remote = read_state(self.storage, self.repo)[0]["refs"]
        # Commits the server already has: its refs we have locally, plus what we
        # fetched from this remote before (published packs are never removed
        # while referenced, so those objects are still there).
        tracking = git("for-each-ref", "--format=%(objectname)", "refs/remotes/%s/" % self.remote)
        have = sorted({sha for sha in remote.values() if local_has(sha)} | set(tracking.decode().split()))
        updates, replies = [], {}
        for line in lines:
            spec = line[len("push "):]
            force = spec.startswith("+")
            src, _, dst = spec.lstrip("+").partition(":")
            if not src:
                replies[dst] = "error %s deleting refs is not supported" % dst
                continue
            try:
                if git("cat-file", "-t", src).decode().strip() != "commit":
                    raise ValueError("only refs that point at commits are supported")
                new = git("rev-parse", "--verify", src + "^{commit}").decode().strip()
            except Exception as e:  # noqa: BLE001 - report to git
                replies[dst] = "error %s %s" % (dst, str(e).replace("\n", " "))
                continue
            old = remote.get(dst, ZERO)
            # Cheap checks before uploading anything (the server checks again):
            if old != ZERO and not force:
                if not local_has(old):
                    replies[dst] = "error %s fetch first: the remote has commits you don't" % dst
                    continue
                if subprocess.run(["git", "merge-base", "--is-ancestor", old, new]).returncode != 0:
                    replies[dst] = "error %s non-fast-forward" % dst
                    continue
            updates.append({"ref": dst, "old": old, "new": new, "force": force})

        if updates and replies:
            # Pushes are all-or-nothing: if any branch was refused, push none.
            for u in updates:
                replies[u["ref"]] = "error %s not pushed: another branch in this push was refused" % u["ref"]
            updates = []

        if updates:
            push_id = uuid.uuid4().hex
            try:
                packs = self._upload(push_id, [u["new"] for u in updates], have)
                manifest = {"packs": packs, "updates": updates}
                self.storage.put(incoming_prefix(self.repo, push_id) + "manifest.json",
                                 json.dumps(manifest).encode())
                results = run_push(self.storage, self.repo, push_id, updates)
            except Exception as e:  # noqa: BLE001
                results = [{"ref": u["ref"], "ok": False, "error": str(e).replace("\n", " ")} for u in updates]
            for r in results:
                replies[r["ref"]] = "ok %s" % r["ref"] if r["ok"] else "error %s %s" % (r["ref"], r["error"])

        for line in lines:
            dst = line[len("push "):].lstrip("+").partition(":")[2]
            self.write(replies.get(dst, "error %s not processed" % dst) + "\n")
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
