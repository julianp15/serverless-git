"""Repository layout in the bucket, and the rules the server enforces.

    <repo>/refs.json            {"head": "refs/heads/main", "refs": {name: sha}}   server only
    <repo>/packs.json           {"packs": [...], "retired": [...]}                 server only
    <repo>/packs/<id>.pack      verified git packfiles                             server only
    <repo>/graph/<xx>.json      commit graph shards (see graph.py)                 server only
    incoming/<repo>/<push>/...  what a client uploads for one push                 clients
    work/<repo>/<push>/...      scratch files for the verify pipeline              server only

All refs live in ONE object, updated with a single compare-and-swap on its ETag.
A push that moves several branches either moves all of them or none.
Clients can only write under incoming/, so everything under <repo>/ is written
by the server's Lambdas after verification.
"""

from __future__ import annotations

import json
import re
import time
from typing import Dict, List, Optional, Tuple

from .graph import Graph
from .storage import NotFound, PreconditionFailed, Storage

ZERO = "0" * 40
_SHA = re.compile(r"^[0-9a-f]{40}$")
_REF = re.compile(r"^refs/(heads|tags)/[A-Za-z0-9._/-]+$")
REPO_NAME = re.compile(r"^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$")
_RESERVED = {"incoming", "work"}


def valid_repo(repo: str) -> bool:
    parts = repo.split("/")
    return bool(REPO_NAME.match(repo)) and ".." not in parts and parts[0] not in _RESERVED


def is_sha(s: str) -> bool:
    return bool(_SHA.match(s or ""))


def _dump(obj) -> bytes:
    return json.dumps(obj, indent=1, sort_keys=True).encode()


# ---- refs ------------------------------------------------------------------

def refs_key(repo: str) -> str:
    return "%s/refs.json" % repo


def read_state(storage: Storage, repo: str) -> Tuple[dict, Optional[str]]:
    """Return ({"head": ..., "refs": {...}}, etag or None if the repo is empty)."""
    try:
        data, etag = storage.get(refs_key(repo))
    except NotFound:
        return {"head": None, "refs": {}}, None
    return json.loads(data), etag


def read_refs(storage: Storage, repo: str) -> Dict[str, str]:
    return dict(read_state(storage, repo)[0]["refs"])


def read_head(storage: Storage, repo: str) -> Optional[str]:
    return read_state(storage, repo)[0].get("head")


class UpdateRejected(Exception):
    pass


def check_update(state: dict, graph: Optional[Graph], u: dict) -> None:
    """Raise UpdateRejected if ``u`` ({ref, old, new, force}) can't apply to ``state``.
    With ``graph=None`` only the cheap checks run (names, stale)."""
    ref, new = u.get("ref", ""), u.get("new", "")
    old = u.get("old") or None
    if old == ZERO:
        old = None
    if not _REF.match(ref) or ".." in ref:
        raise UpdateRejected("invalid ref name")
    if not is_sha(new) or new == ZERO:
        raise UpdateRejected("invalid new sha (deletes not supported)")
    current = state["refs"].get(ref)
    if current != old:
        raise UpdateRejected("stale info: remote is at %s" % (current or "nothing"))
    if graph is None:
        return
    if graph.get(new) is None:
        raise UpdateRejected("commit %s was not uploaded and verified" % new)
    if old is not None and not u.get("force") and not graph.is_ancestor(old, new):
        raise UpdateRejected("non-fast-forward")


def apply_updates(
    storage: Storage, repo: str, updates: List[dict], graph: Optional[Graph] = None, retries: int = 20
) -> List[dict]:
    """Apply a push's ref updates all-or-nothing, with one compare-and-swap.

    If refs.json changed under us (another push to *any* branch), re-read and
    re-check everything, then try again. A push only fails on a real conflict,
    such as someone else moving the same branch first. Returns [{ref, ok, error}].
    """
    graph = graph or Graph(storage, repo)
    if not updates:
        return []
    if len({u.get("ref") for u in updates}) != len(updates):
        return [{"ref": u.get("ref"), "ok": False, "error": "ref listed twice"} for u in updates]
    for _ in range(retries):
        state, etag = read_state(storage, repo)
        errors = {}
        for u in updates:
            try:
                check_update(state, graph, u)
            except UpdateRejected as e:
                errors[u["ref"]] = str(e)
        if errors:
            return [
                {
                    "ref": u["ref"],
                    "ok": False,
                    "error": errors.get(u["ref"])
                    or "not applied: another ref in this push was rejected (pushes are all-or-nothing)",
                }
                for u in updates
            ]
        new_state = {"head": state.get("head"), "refs": dict(state["refs"])}
        for u in updates:
            new_state["refs"][u["ref"]] = u["new"]
        if not new_state["head"]:  # the first branch pushed becomes HEAD
            heads = [u["ref"] for u in updates if u["ref"].startswith("refs/heads/")]
            if heads:
                new_state["head"] = "refs/heads/main" if "refs/heads/main" in heads else heads[0]
        try:
            if etag is None:
                storage.put(refs_key(repo), _dump(new_state), if_none_match=True)
            else:
                storage.put(refs_key(repo), _dump(new_state), if_match=etag)
        except PreconditionFailed:
            continue  # refs.json moved: re-check against the new state
        return [{"ref": u["ref"], "ok": True, "error": None} for u in updates]
    return [{"ref": u["ref"], "ok": False, "error": "lost race: too many concurrent pushes, retry"} for u in updates]


# ---- pack manifest -----------------------------------------------------------

def packs_key(repo: str) -> str:
    return "%s/packs.json" % repo


def pack_key(repo: str, name: str) -> str:
    return "%s/packs/%s.pack" % (repo, name)


def read_packs(storage: Storage, repo: str) -> Tuple[dict, Optional[str]]:
    """Return ({"packs": [{name, size, count, contains}], "retired": [{name, at}]}, etag).

    ``contains`` lists the original pack names a merged pack replaces (itself for
    a pack that was never merged). A client that already has all of them skips it.
    """
    try:
        data, etag = storage.get(packs_key(repo))
    except NotFound:
        return {"packs": [], "retired": []}, None
    return json.loads(data), etag


def change_packs(storage: Storage, repo: str, change, retries: int = 50) -> dict:
    """Read-modify-write packs.json with compare-and-swap. ``change(manifest)``
    edits the manifest in place; it may raise to abort."""
    for _ in range(retries):
        manifest, etag = read_packs(storage, repo)
        change(manifest)
        try:
            if etag is None:
                storage.put(packs_key(repo), _dump(manifest), if_none_match=True)
            else:
                storage.put(packs_key(repo), _dump(manifest), if_match=etag)
            return manifest
        except PreconditionFailed:
            continue
    raise RuntimeError("could not update packs.json (too much contention)")


def publish_packs(storage: Storage, repo: str, entries: List[dict]) -> None:
    def change(m):
        have = {p["name"] for p in m["packs"]}
        m["packs"].extend(e for e in entries if e["name"] not in have)

    change_packs(storage, repo, change)


def now() -> float:
    return time.time()
