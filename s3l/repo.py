"""Repository layout in the bucket, and the ref-update rules the Lambda enforces.

    <repo>/HEAD                    "ref: refs/heads/main"
    <repo>/refs/heads/<branch>     "<commit sha>"          (written ONLY by the Lambda)
    <repo>/packs/<sha1>.pack       git packfiles            (uploaded by clients)
    <repo>/commits/<sha>           "<parent> <parent> ..."  (commit graph index, by clients)

Ref updates are compare-and-swap on the ref object's ETag, so concurrent pushes
cannot silently overwrite each other and no lock table/database is needed.
"""

from __future__ import annotations

import re
from collections import deque
from typing import Dict, List, Optional, Tuple

from .storage import NotFound, PreconditionFailed, Storage

ZERO = "0" * 40
_SHA = re.compile(r"^[0-9a-f]{40}$")
_REF = re.compile(r"^refs/(heads|tags)/[A-Za-z0-9._/-]+$")


def ref_key(repo: str, ref: str) -> str:
    return "%s/%s" % (repo, ref)


def read_refs(storage: Storage, repo: str) -> Dict[str, Tuple[str, str]]:
    """Return {refname: (sha, etag)}."""
    out = {}
    prefix = "%s/refs/" % repo
    for key in storage.list(prefix):
        try:
            data, etag = storage.get(key)
        except NotFound:
            continue
        out[key[len(repo) + 1 :]] = (data.decode().strip(), etag)
    return out


def read_head(storage: Storage, repo: str) -> Optional[str]:
    try:
        data, _ = storage.get("%s/HEAD" % repo)
    except NotFound:
        return None
    text = data.decode().strip()
    return text[len("ref: ") :] if text.startswith("ref: ") else None


def commit_parents(storage: Storage, repo: str, sha: str) -> Optional[List[str]]:
    try:
        data, _ = storage.get("%s/commits/%s" % (repo, sha))
    except NotFound:
        return None
    return data.decode().split()


def is_ancestor(storage: Storage, repo: str, old: str, new: str, limit: int = 100000) -> bool:
    """Walk parents from ``new`` looking for ``old`` (BFS over the commit index)."""
    seen = set()
    queue = deque([new])
    while queue and len(seen) < limit:
        sha = queue.popleft()
        if sha == old:
            return True
        if sha in seen:
            continue
        seen.add(sha)
        queue.extend(commit_parents(storage, repo, sha) or [])
    return False


class UpdateRejected(Exception):
    pass


def update_ref(
    storage: Storage, repo: str, ref: str, old: Optional[str], new: str, force: bool = False
) -> None:
    """Move ``ref`` from ``old`` (None/ZERO = create) to ``new``.

    Rejects when:
      * the ref is not where the client thinks it is ("stale"),
      * ``new`` was never uploaded (no commit index entry),
      * the move is not a fast-forward (unless ``force``),
      * another writer wins the conditional PUT in between ("lost race").
    """
    if not _REF.match(ref) or ".." in ref:
        raise UpdateRejected("invalid ref name")
    if not _SHA.match(new) or new == ZERO:
        raise UpdateRejected("invalid new sha (deletes not supported)")
    if old == ZERO:
        old = None

    key = ref_key(repo, ref)
    try:
        data, etag = storage.get(key)
        current = data.decode().strip()
    except NotFound:
        current, etag = None, None

    if current != old:
        raise UpdateRejected("stale info: remote is at %s" % (current or "nothing"))
    if commit_parents(storage, repo, new) is None:
        raise UpdateRejected("commit %s not uploaded" % new)
    if old is not None and not force and not is_ancestor(storage, repo, old, new):
        raise UpdateRejected("non-fast-forward")

    try:
        if etag is None:
            storage.put(key, (new + "\n").encode(), if_none_match=True)
        else:
            storage.put(key, (new + "\n").encode(), if_match=etag)
    except PreconditionFailed:
        raise UpdateRejected("lost race: ref changed concurrently, fetch and retry")

    # First branch pushed becomes HEAD. Create-only, so it never clobbers.
    if ref.startswith("refs/heads/"):
        try:
            storage.put("%s/HEAD" % repo, ("ref: %s\n" % ref).encode(), if_none_match=True)
        except PreconditionFailed:
            pass


def apply_updates(storage: Storage, repo: str, updates: List[dict]) -> List[dict]:
    """Apply a batch of {ref, old, new, force}. Each ref is independent (not atomic
    across refs). Returns [{ref, ok, error}]."""
    results = []
    for u in updates:
        try:
            update_ref(storage, repo, u["ref"], u.get("old"), u["new"], bool(u.get("force")))
            results.append({"ref": u["ref"], "ok": True, "error": None})
        except UpdateRejected as e:
            results.append({"ref": u["ref"], "ok": False, "error": str(e)})
    return results
