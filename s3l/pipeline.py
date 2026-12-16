"""The server side of a push, as small steps that each fit easily inside one Lambda.

    client uploads   incoming/<repo>/<push>/commits.pack, data.pack, manifest.json
         |
    plan            check the manifest, read pack headers, write the list of pieces
         |
    verify_piece    x N, in parallel (Step Functions Distributed Map). Each reads only
         |          its own byte range of a pack, streams through it, and writes what
         |          it found (object count, commits with their parents) to work/.
    commit          combine the piece results, copy packs into <repo>/packs/, add the
         |          verified commits to the graph, then move all refs in one CAS.
    compact         (async, when there are many small packs) merge them into one.

No step ever holds a whole pack in memory, and none depends on the size of the
push to finish in time: a bigger push just means more pieces running side by side.
Step results go to S3, not through Step Functions, so its 256 KB payload limit
doesn't cap how many commits a push can have.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
from typing import Dict, List

from .graph import Graph, MissingParent
from .pack import (
    COMMIT,
    HEADER_SIZE,
    TAG,
    TRAILER_SIZE,
    PackError,
    concat_packs,
    iter_objects,
    parse_commit,
    parse_header,
)
from .repo import (
    ZERO,
    apply_updates,
    change_packs,
    check_update,
    now,
    pack_key,
    publish_packs,
    read_packs,
    read_state,
    UpdateRejected,
    valid_repo,
)
from .storage import NotFound, PreconditionFailed, Storage

MAX_PIECES = 10000
MAX_UPDATES = 100
_PUSH_ID = re.compile(r"^[0-9a-f]{32}$")
_PACK_NAMES = {"commits.pack": "commits", "data.pack": "data"}

# Compaction: merge packs smaller than this, when at least MIN_PACKS of them exist,
# at most MAX_BYTES at a time (the merged pack is built on the Lambda's /tmp disk).
COMPACT_SMALL = int(os.environ.get("S3L_COMPACT_SMALL", 32 * 1024 * 1024))
COMPACT_MIN_PACKS = int(os.environ.get("S3L_COMPACT_MIN_PACKS", 8))
COMPACT_MAX_BYTES = int(os.environ.get("S3L_COMPACT_MAX_BYTES", 2 * 1024 * 1024 * 1024))
RETIRE_GRACE_SECONDS = int(os.environ.get("S3L_RETIRE_GRACE", 3600))


class PushRejected(Exception):
    pass


def incoming_prefix(repo: str, push_id: str) -> str:
    return "incoming/%s/%s/" % (repo, push_id)


def work_prefix(repo: str, push_id: str) -> str:
    return "work/%s/%s/" % (repo, push_id)


def _check_ids(repo: str, push_id: str) -> None:
    if not valid_repo(repo):
        raise PushRejected("invalid repo name")
    if not _PUSH_ID.match(push_id or ""):
        raise PushRejected("invalid push id")


def _json(storage: Storage, key: str):
    return json.loads(storage.get(key)[0])


# ---- plan --------------------------------------------------------------------

def plan(storage: Storage, repo: str, push_id: str) -> dict:
    """Validate what the client uploaded and split the work into pieces.

    The client proposes piece boundaries (it knows where objects start, from
    `git index-pack`); we only check they tile the pack exactly. A lying client
    just makes verify_piece fail, because a piece must start and end on an object.
    """
    _check_ids(repo, push_id)
    inc = incoming_prefix(repo, push_id)
    try:
        manifest = _json(storage, inc + "manifest.json")
    except NotFound:
        raise PushRejected("push manifest not found")
    updates = manifest.get("updates") or []
    if not isinstance(updates, list) or not 1 <= len(updates) <= MAX_UPDATES:
        raise PushRejected("a push must have 1 to %d ref updates" % MAX_UPDATES)

    packs, tasks = [], []
    for p in manifest.get("packs") or []:
        name = p.get("name")
        if name not in _PACK_NAMES or any(x["name"] == name for x in packs):
            raise PushRejected("unexpected pack %r" % name)
        key = inc + name
        size, etag = storage.head(key)
        with storage.open_range(key, 0, HEADER_SIZE, if_match=etag) as f:
            count = parse_header(f.read(HEADER_SIZE))
        with storage.open_range(key, size - TRAILER_SIZE, size, if_match=etag) as f:
            pack_id = f.read(TRAILER_SIZE).hex()
        pieces = p.get("pieces") or []
        pos = HEADER_SIZE
        for start, end in pieces:
            if start != pos or end <= start:
                raise PushRejected("pieces of %s don't cover the pack exactly" % name)
            pos = end
        if pos != size - TRAILER_SIZE:
            raise PushRejected("pieces of %s don't cover the pack exactly" % name)
        packs.append({"name": name, "kind": _PACK_NAMES[name], "etag": etag, "size": size,
                      "count": count, "id": pack_id})
        for i, (start, end) in enumerate(pieces):
            tasks.append({"repo": repo, "push_id": push_id, "pack": name, "kind": _PACK_NAMES[name],
                          "etag": etag, "start": start, "end": end, "index": i})
    if len(tasks) > MAX_PIECES:
        raise PushRejected("too many pieces (max %d)" % MAX_PIECES)

    work = work_prefix(repo, push_id)
    storage.put(work + "plan.json", json.dumps({"packs": packs, "updates": updates}).encode())
    storage.put(work + "tasks.json", json.dumps(tasks).encode())
    return {"repo": repo, "push_id": push_id, "tasks_key": work + "tasks.json", "pieces": len(tasks)}


# ---- verify one piece ----------------------------------------------------------

def verify_piece(storage: Storage, task: dict) -> dict:
    """Stream through one piece and record what's in it. Never raises on bad
    data: the error is recorded and the commit step rejects the push."""
    repo, push_id = task["repo"], task["push_id"]
    _check_ids(repo, push_id)
    key = incoming_prefix(repo, push_id) + task["pack"]
    out_key = work_prefix(repo, push_id) + "pieces/%s-%05d.json" % (task["pack"], int(task["index"]))
    result: Dict[str, object] = {"objects": 0, "commits": {}, "error": None}
    commits: Dict[str, List[str]] = {}
    try:
        with storage.open_range(key, task["start"], task["end"], if_match=task["etag"]) as f:
            for obj in iter_objects(f, task["start"], task["end"]):
                result["objects"] = int(result["objects"]) + 1  # type: ignore[call-overload]
                if task["kind"] == "commits":
                    # Commits travel in their own pack with no deltas, so each
                    # one's id is computed here from its real bytes.
                    if obj.type != COMMIT or obj.data is None or obj.sha is None:
                        raise PackError("commits pack may only contain whole commit objects")
                    commits[obj.sha] = list(parse_commit(obj.data)["parents"])  # type: ignore[arg-type]
                elif obj.type in (COMMIT, TAG):
                    raise PackError("data pack may not contain commits or tags")
    except (PackError, PreconditionFailed) as e:
        result["error"] = "%s piece %d: %s" % (task["pack"], task["index"], e)
    result["commits"] = commits
    storage.put(out_key, json.dumps(result).encode())
    return {"ok": result["error"] is None, "objects": result["objects"]}


# ---- commit ----------------------------------------------------------------------

def _reject(repo: str, updates: List[dict], msg: str) -> dict:
    return {"repo": repo, "compact": False,
            "results": [{"ref": u.get("ref"), "ok": False, "error": msg} for u in updates]}


def commit(storage: Storage, repo: str, push_id: str) -> dict:
    """Combine piece results, publish packs and commits, then move the refs."""
    _check_ids(repo, push_id)
    work = work_prefix(repo, push_id)
    p = _json(storage, work + "plan.json")
    packs, updates = p["packs"], p["updates"]

    # Cheap check first: if the client's view of the refs is already out of
    # date, stop before copying anything.
    state, _ = read_state(storage, repo)
    try:
        for u in updates:
            check_update(state, None, u)
    except UpdateRejected as e:
        return _reject(repo, updates, str(e))

    commits: Dict[str, List[str]] = {}
    pieces = 0
    for pk in packs:
        seen = 0
        piece_keys = storage.list(work + "pieces/%s-" % pk["name"])
        pieces += len(piece_keys)
        for k in piece_keys:
            r = _json(storage, k)
            if r["error"]:
                return _reject(repo, updates, "pack verification failed: " + r["error"])
            seen += r["objects"]
            commits.update(r["commits"])
        if seen != pk["count"]:
            return _reject(repo, updates, "%s: header says %d objects, pieces had %d"
                           % (pk["name"], pk["count"], seen))

    # Publish packs before refs, so a client that sees a new ref can always
    # find its objects. Copy is server-side and checks the ETag we verified.
    entries = []
    for pk in packs:
        dst = pack_key(repo, pk["id"])
        if not storage.exists(dst):
            try:
                storage.copy(incoming_prefix(repo, push_id) + pk["name"], dst, if_match=pk["etag"])
            except PreconditionFailed:
                return _reject(repo, updates, "%s changed after it was verified" % pk["name"])
        entries.append({"name": pk["id"], "size": pk["size"], "count": pk["count"], "contains": [pk["id"]]})
    publish_packs(storage, repo, entries)

    graph = Graph(storage, repo)
    try:
        graph.add(commits)
    except MissingParent as e:
        return _reject(repo, updates, "commit parent %s is missing (not in this push or the repo)" % e)

    results = apply_updates(storage, repo, updates, graph)
    manifest, _ = read_packs(storage, repo)
    small = [x for x in manifest["packs"] if x["size"] < COMPACT_SMALL]
    return {"repo": repo, "results": results, "pieces": pieces, "commits": len(commits),
            "compact": len(small) >= COMPACT_MIN_PACKS}


# ---- compact ---------------------------------------------------------------------

def compact(storage: Storage, repo: str, at: float = None) -> dict:
    """Merge small packs into one, and delete packs retired long enough ago
    that no client can still be downloading them."""
    if not valid_repo(repo):
        raise PushRejected("invalid repo name")
    at = now() if at is None else at
    manifest, _ = read_packs(storage, repo)

    # 1. Delete packs retired more than the grace period ago.
    old = [r["name"] for r in manifest.get("retired", []) if at - r["at"] >= RETIRE_GRACE_SECONDS]
    for name in old:
        storage.delete(pack_key(repo, name))
    if old:
        change_packs(storage, repo, lambda m: m.__setitem__(
            "retired", [r for r in m.get("retired", []) if r["name"] not in old]))

    # 2. Merge small packs.
    small = sorted((x for x in manifest["packs"] if x["size"] < COMPACT_SMALL), key=lambda x: x["name"])
    chosen, total = [], 0
    for x in small:
        if total + x["size"] > COMPACT_MAX_BYTES:
            break
        chosen.append(x)
        total += x["size"]
    if len(chosen) < max(2, COMPACT_MIN_PACKS):
        return {"merged": 0, "deleted": len(old)}

    with tempfile.TemporaryFile() as tmp:
        sources = []
        try:
            for x in chosen:
                size, _ = storage.head(pack_key(repo, x["name"]))
                sources.append(storage.open_range(pack_key(repo, x["name"]), HEADER_SIZE, size))
            new_id = concat_packs(sources, [x["count"] for x in chosen], tmp)
        finally:
            for s in sources:
                s.close()
        size = tmp.tell()
        tmp.seek(0)
        storage.put_file(pack_key(repo, new_id), tmp)

    names = {x["name"] for x in chosen}
    merged = {"name": new_id, "size": size, "count": sum(x["count"] for x in chosen),
              "contains": sorted({c for x in chosen for c in x["contains"]})}

    def change(m):
        present = {x["name"] for x in m["packs"]}
        if not names <= present:  # someone else compacted meanwhile
            raise _Abort()
        m["packs"] = [x for x in m["packs"] if x["name"] not in names] + [merged]
        m.setdefault("retired", []).extend({"name": n, "at": at} for n in sorted(names))

    try:
        change_packs(storage, repo, change)
    except _Abort:
        storage.delete(pack_key(repo, new_id))
        return {"merged": 0, "deleted": len(old)}
    return {"merged": len(chosen), "into": new_id, "deleted": len(old)}


class _Abort(Exception):
    pass


# ---- run everything in-process (offline / tests) ------------------------------

def run_push_locally(storage: Storage, repo: str, push_id: str, workers: int = 8) -> dict:
    """What the Step Functions state machine does, in one process."""
    from concurrent.futures import ThreadPoolExecutor

    try:
        p = plan(storage, repo, push_id)
    except (PushRejected, PackError, NotFound) as e:
        return {"error": str(e)}
    tasks = _json(storage, p["tasks_key"])
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(lambda t: verify_piece(storage, t), tasks))
    out = commit(storage, repo, push_id)
    if out.get("compact"):
        compact(storage, repo)
    return out


__all__ = ["plan", "verify_piece", "commit", "compact", "run_push_locally", "PushRejected", "ZERO"]
