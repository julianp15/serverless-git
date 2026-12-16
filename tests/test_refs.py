"""Ref rules on the local backend: one refs.json, one compare-and-swap per push."""

import threading

import pytest

from s3l.graph import Graph
from s3l.repo import apply_updates, read_head, read_refs
from s3l.storage import LocalStorage, PreconditionFailed

A, B, C, D, E = ("a" * 40, "b" * 40, "c" * 40, "d" * 40, "e" * 40)


@pytest.fixture
def store(tmp_path):
    s = LocalStorage(str(tmp_path / "bucket"))
    # commit graph: A <- B <- C, and A <- D (D diverges from B/C)
    Graph(s, "r").add({A: [], B: [A], C: [B], D: [A]})
    return s


def upd(ref, old, new, force=False):
    return {"ref": ref, "old": old, "new": new, "force": force}


def ok(results):
    return all(r["ok"] for r in results)


def test_local_storage_conditional_writes(tmp_path):
    s = LocalStorage(str(tmp_path))
    etag = s.put("k", b"1", if_none_match=True)
    with pytest.raises(PreconditionFailed):
        s.put("k", b"2", if_none_match=True)
    with pytest.raises(PreconditionFailed):
        s.put("k", b"2", if_match='"nope"')
    s.put("k", b"2", if_match=etag)
    assert s.get("k")[0] == b"2"


def test_create_then_fast_forward(store):
    assert ok(apply_updates(store, "r", [upd("refs/heads/main", None, A)]))
    assert ok(apply_updates(store, "r", [upd("refs/heads/main", A, C)]))
    assert read_refs(store, "r")["refs/heads/main"] == C
    assert read_head(store, "r") == "refs/heads/main"


def test_rejects_non_fast_forward_unless_forced(store):
    apply_updates(store, "r", [upd("refs/heads/main", None, B)])
    r = apply_updates(store, "r", [upd("refs/heads/main", B, D)])[0]
    assert not r["ok"] and "non-fast-forward" in r["error"]
    assert ok(apply_updates(store, "r", [upd("refs/heads/main", B, D, force=True)]))
    assert read_refs(store, "r")["refs/heads/main"] == D


def test_rejects_stale_unknown_and_invalid(store):
    apply_updates(store, "r", [upd("refs/heads/main", None, A)])
    assert "stale" in apply_updates(store, "r", [upd("refs/heads/main", None, B)])[0]["error"]
    assert "not uploaded" in apply_updates(store, "r", [upd("refs/heads/main", A, E)])[0]["error"]
    assert "invalid ref" in apply_updates(store, "r", [upd("refs/heads/../x", A, B)])[0]["error"]


def test_multi_ref_push_is_all_or_nothing(store):
    apply_updates(store, "r", [upd("refs/heads/main", None, B)])
    # main: B -> D is not a fast-forward, so the new branch must not be created either
    res = apply_updates(store, "r", [upd("refs/heads/feature", None, C), upd("refs/heads/main", B, D)])
    assert not any(r["ok"] for r in res)
    assert "all-or-nothing" in res[0]["error"] and "non-fast-forward" in res[1]["error"]
    assert read_refs(store, "r") == {"refs/heads/main": B}
    # both valid: both move together
    assert ok(apply_updates(store, "r", [upd("refs/heads/feature", None, C), upd("refs/heads/main", B, C)]))
    assert read_refs(store, "r") == {"refs/heads/main": C, "refs/heads/feature": C}


@pytest.mark.parametrize("round_", range(20))
def test_concurrent_updates_exactly_one_wins(store, round_):
    """Two pushers both saw main at A and race to move it (to C and to D).
    Both are fast-forwards from A, so only the compare-and-swap decides."""
    apply_updates(store, "r", [upd("refs/heads/main", None, A)])
    barrier = threading.Barrier(2)
    results = {}

    def push(new):
        barrier.wait()
        results[new] = apply_updates(store, "r", [upd("refs/heads/main", A, new)])[0]

    threads = [threading.Thread(target=push, args=(x,)) for x in (C, D)]
    [t.start() for t in threads]
    [t.join() for t in threads]

    winners = [sha for sha, r in results.items() if r["ok"]]
    losers = [r for r in results.values() if not r["ok"]]
    assert len(winners) == 1 and len(losers) == 1
    assert "stale" in losers[0]["error"]
    assert read_refs(store, "r")["refs/heads/main"] == winners[0]


@pytest.mark.parametrize("round_", range(10))
def test_concurrent_pushes_to_different_branches_both_win(store, round_):
    """Both branches live in one refs.json, so the two writes collide on the CAS.
    The loser re-reads, sees its own branch is still fine, and retries."""
    barrier = threading.Barrier(2)
    results = {}

    def push(ref, new):
        barrier.wait()
        results[ref] = apply_updates(store, "r", [upd(ref, None, new)])[0]

    threads = [threading.Thread(target=push, args=a) for a in (("refs/heads/x", C), ("refs/heads/y", D))]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert all(r["ok"] for r in results.values()), results
    assert read_refs(store, "r") == {"refs/heads/x": C, "refs/heads/y": D}
