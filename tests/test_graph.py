"""The sharded commit graph with generation numbers."""

import hashlib
import threading

import pytest

from s3l.graph import Graph, MissingParent
from s3l.storage import LocalStorage


def sha(i):
    return hashlib.sha1(str(i).encode()).hexdigest()


@pytest.fixture
def store(tmp_path):
    return LocalStorage(str(tmp_path / "bucket"))


def linear(n):
    return {sha(i): ([sha(i - 1)] if i else []) for i in range(n)}


def test_generations(store):
    g = Graph(store, "r")
    g.add({sha(0): [], sha(1): [sha(0)], sha(2): [sha(0)], sha(3): [sha(1), sha(2)]})
    assert [g.get(sha(i))[0] for i in range(4)] == [1, 2, 2, 3]


def test_long_history_needs_at_most_one_read_per_shard(store):
    """Old design: one GET per commit walked. 20,000 commits apart would be 20,000
    GETs. Now: at most 256 (one per shard), whatever the distance."""
    n = 20000
    Graph(store, "r").add(linear(n))
    g = Graph(store, "r")
    assert g.is_ancestor(sha(0), sha(n - 1))
    assert g.reads <= 256


def test_generation_numbers_stop_the_walk_early(store):
    """Checking a commit against an unrelated, much newer one ends immediately:
    nothing below the target's generation is walked."""
    commits = linear(5000)
    commits[sha("side")] = [sha(4990)]  # a branch off near the tip
    Graph(store, "r").add(commits)
    g = Graph(store, "r")
    assert not g.is_ancestor(sha("side"), sha(4999))
    assert g.reads <= 12  # touched only the few commits above gen(side)


def test_missing_parent_is_rejected(store):
    with pytest.raises(MissingParent):
        Graph(store, "r").add({sha(1): [sha(0)]})


def test_incremental_add_uses_existing_generations(store):
    Graph(store, "r").add(linear(10))
    g = Graph(store, "r")
    g.add({sha(10): [sha(9)]})
    assert g.get(sha(10))[0] == 11
    assert g.is_ancestor(sha(0), sha(10))


def test_concurrent_adds_to_the_same_shards_all_land(store):
    Graph(store, "r").add({sha(0): []})
    batches = [{sha("%d-%d" % (t, i)): [sha(0)] for i in range(200)} for t in range(4)]
    barrier = threading.Barrier(4)

    def add(b):
        barrier.wait()
        Graph(store, "r").add(b)

    ts = [threading.Thread(target=add, args=(b,)) for b in batches]
    [t.start() for t in ts]
    [t.join() for t in ts]
    g = Graph(store, "r")
    assert all(g.get(s) == (2, [sha(0)]) for b in batches for s in b)
