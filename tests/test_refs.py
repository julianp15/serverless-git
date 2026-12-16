"""Ref compare-and-swap rules, on the local backend."""

import threading

import pytest

from s3l.repo import UpdateRejected, apply_updates, read_head, read_refs, update_ref
from s3l.storage import LocalStorage, PreconditionFailed

A, B, C, D = ("a" * 40, "b" * 40, "c" * 40, "d" * 40)


@pytest.fixture
def store(tmp_path):
    s = LocalStorage(str(tmp_path / "bucket"))
    # commit graph: A <- B <- C, and A <- D (D diverges from B/C)
    s.put("r/commits/" + A, b"")
    s.put("r/commits/" + B, A.encode())
    s.put("r/commits/" + C, B.encode())
    s.put("r/commits/" + D, A.encode())
    return s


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
    update_ref(store, "r", "refs/heads/main", None, A)
    update_ref(store, "r", "refs/heads/main", A, C)
    assert read_refs(store, "r")["refs/heads/main"][0] == C
    assert read_head(store, "r") == "refs/heads/main"


def test_rejects_non_fast_forward_unless_forced(store):
    update_ref(store, "r", "refs/heads/main", None, B)
    with pytest.raises(UpdateRejected, match="non-fast-forward"):
        update_ref(store, "r", "refs/heads/main", B, D)
    update_ref(store, "r", "refs/heads/main", B, D, force=True)
    assert read_refs(store, "r")["refs/heads/main"][0] == D


def test_rejects_stale_old_value(store):
    update_ref(store, "r", "refs/heads/main", None, B)
    with pytest.raises(UpdateRejected, match="stale"):
        update_ref(store, "r", "refs/heads/main", A, C)  # client thinks it's at A


def test_rejects_create_when_exists_and_unknown_commit(store):
    update_ref(store, "r", "refs/heads/main", None, A)
    with pytest.raises(UpdateRejected, match="stale"):
        update_ref(store, "r", "refs/heads/main", None, B)
    with pytest.raises(UpdateRejected, match="not uploaded"):
        update_ref(store, "r", "refs/heads/main", A, "e" * 40)
    with pytest.raises(UpdateRejected, match="invalid ref"):
        update_ref(store, "r", "refs/heads/../x", A, B)


@pytest.mark.parametrize("round_", range(20))
def test_concurrent_updates_exactly_one_wins(store, round_):
    """Two pushers both saw the ref at A and race to move it (to C and to D).
    Both are fast-forwards from A, so only the compare-and-swap decides."""
    update_ref(store, "r", "refs/heads/main", None, A)
    barrier = threading.Barrier(2)
    results = {}

    def push(new):
        barrier.wait()
        results[new] = apply_updates(store, "r", [{"ref": "refs/heads/main", "old": A, "new": new}])[0]

    threads = [threading.Thread(target=push, args=(x,)) for x in (C, D)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    winners = [sha for sha, r in results.items() if r["ok"]]
    losers = [r for r in results.values() if not r["ok"]]
    assert len(winners) == 1 and len(losers) == 1
    assert "stale" in losers[0]["error"] or "lost race" in losers[0]["error"]
    assert read_refs(store, "r")["refs/heads/main"][0] == winners[0]
