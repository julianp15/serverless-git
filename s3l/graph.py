"""The commit graph, stored as a few sharded JSON files instead of one file per commit.

    <repo>/graph/<first 2 hex chars of sha>.json   {sha: [generation, [parent, ...]]}

* **Sharded:** 256 files at most, whatever the history length. Answering "is A an
  ancestor of B?" reads each shard at most once (they're cached), so it costs at
  most 256 GETs instead of one GET per commit.
* **Generation numbers:** a root commit has generation 1; any other commit has
  1 + the highest generation among its parents. If gen(X) <= gen(A) and X != A,
  A can't be an ancestor of X, so the walk skips that whole part of history.
* **Written only by the server**, from commits it parsed and hashed itself (see
  ``pipeline.verify_piece``), so the client can't fake ancestry.
* **Append-only** and merged with compare-and-swap, so concurrent pushes can add
  commits at the same time without a lock.
"""

from __future__ import annotations

import json
from typing import Dict, List, Optional, Tuple

from .storage import NotFound, PreconditionFailed, Storage

SHARD_CHARS = 2
Entry = Tuple[int, List[str]]  # (generation, parents)


class MissingParent(Exception):
    pass


def shard_of(sha: str) -> str:
    return sha[:SHARD_CHARS]


class Graph:
    def __init__(self, storage: Storage, repo: str):
        self.storage = storage
        self.repo = repo
        self._shards: Dict[str, Dict[str, list]] = {}
        self.reads = 0  # GETs issued; the tests check it stays small

    def _key(self, shard: str) -> str:
        return "%s/graph/%s.json" % (self.repo, shard)

    def _load(self, shard: str) -> Tuple[Dict[str, list], Optional[str]]:
        self.reads += 1
        try:
            data, etag = self.storage.get(self._key(shard))
        except NotFound:
            return {}, None
        return json.loads(data), etag

    def _shard(self, shard: str) -> Dict[str, list]:
        if shard not in self._shards:
            self._shards[shard] = self._load(shard)[0]
        return self._shards[shard]

    def get(self, sha: str) -> Optional[Entry]:
        e = self._shard(shard_of(sha)).get(sha)
        return (e[0], e[1]) if e else None

    def is_ancestor(self, old: str, new: str) -> bool:
        """True if ``old`` is reachable from ``new`` (or equal to it)."""
        target = self.get(old)
        if target is None:
            return False
        gen_old = target[0]
        stack, seen = [new], set()
        while stack:
            sha = stack.pop()
            if sha == old:
                return True
            if sha in seen:
                continue
            seen.add(sha)
            entry = self.get(sha)
            if entry is None or entry[0] <= gen_old:
                continue  # can't lead back to `old`
            stack.extend(entry[1])
        return False

    def add(self, commits: Dict[str, List[str]]) -> int:
        """Add verified commits ({sha: parents}). Every parent must be in this
        batch or already in the graph. Returns how many were new."""
        gens: Dict[str, int] = {}

        def gen_of(sha: str) -> int:
            # Iterative post-order walk, so a 100k-commit push can't overflow the stack.
            if sha in gens:
                return gens[sha]
            stack = [sha]
            while stack:
                cur = stack[-1]
                if cur in gens:
                    stack.pop()
                    continue
                if cur not in commits:
                    known = self.get(cur)
                    if known is None:
                        raise MissingParent(cur)
                    gens[cur] = known[0]
                    stack.pop()
                    continue
                todo = [p for p in commits[cur] if p not in gens]
                if todo:
                    stack.extend(todo)
                    continue
                gens[cur] = 1 + max((gens[p] for p in commits[cur]), default=0)
                stack.pop()
            return gens[sha]

        by_shard: Dict[str, Dict[str, list]] = {}
        for sha, parents in commits.items():
            by_shard.setdefault(shard_of(sha), {})[sha] = [gen_of(sha), list(parents)]

        added = 0
        for shard, entries in sorted(by_shard.items()):
            for _ in range(50):
                current, etag = self._load(shard)
                fresh = {k: v for k, v in entries.items() if k not in current}
                if not fresh:
                    break
                current.update(fresh)
                body = json.dumps(current, separators=(",", ":"), sort_keys=True).encode()
                try:
                    if etag is None:
                        self.storage.put(self._key(shard), body, if_none_match=True)
                    else:
                        self.storage.put(self._key(shard), body, if_match=etag)
                except PreconditionFailed:
                    continue  # another push merged into this shard first: reload, retry
                added += len(fresh)
                break
            else:
                raise RuntimeError("could not update graph shard %s (too much contention)" % shard)
            self._shards[shard] = current
        return added
