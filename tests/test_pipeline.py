"""The server-side push pipeline (plan -> verify pieces -> commit -> compact),
run in-process on the local backend, including a client that cheats."""

import json
import os

import pytest

from s3l import pipeline
from s3l.graph import Graph
from s3l.pipeline import compact, incoming_prefix, run_push_locally
from s3l.repo import read_packs, read_refs
from s3l.storage import LocalStorage
from tests.conftest import build_push, isolated_git_env, make_history

PUSH1, PUSH2, PUSH3 = "1" * 32, "2" * 32, "3" * 32


@pytest.fixture
def setup(tmp_path):
    env = isolated_git_env(tmp_path)
    shas = make_history(tmp_path / "r", 12, env)
    store = LocalStorage(str(tmp_path / "bucket"))
    return tmp_path / "r", shas, store, env


def push(store, repo_dir, push_id, updates, have=(), env=None, piece_size=300):
    packs = build_push(repo_dir, store, "team/p", push_id, [u["new"] for u in updates], have,
                       piece_size=piece_size, env=env)
    store.put(incoming_prefix("team/p", push_id) + "manifest.json",
              json.dumps({"packs": packs, "updates": updates}).encode())
    return packs


def test_push_is_verified_in_pieces_and_published(setup):
    repo_dir, shas, store, env = setup
    packs = push(store, repo_dir, PUSH1, [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}], env=env)
    assert sum(len(p["pieces"]) for p in packs) > 2
    out = run_push_locally(store, "team/p", PUSH1)
    assert all(r["ok"] for r in out["results"]), out
    assert read_refs(store, "team/p") == {"refs/heads/main": shas[-1]}
    g = Graph(store, "team/p")
    assert g.get(shas[0]) == (1, []) and g.get(shas[-1])[0] == 12
    assert len(read_packs(store, "team/p")[0]["packs"]) == 2


def test_forged_parent_list_is_impossible(setup):
    """The old design trusted a client-written commits/ index. Now ancestry comes
    only from commits the server hashed itself, so a fake 'parent' can't be added:
    the client can only send real commit objects, and their id is their content."""
    repo_dir, shas, store, env = setup
    push(store, repo_dir, PUSH1, [{"ref": "refs/heads/main", "old": None, "new": shas[5]}], env=env)
    assert run_push_locally(store, "team/p", PUSH1)["results"][0]["ok"]
    # A client claiming main can fast-forward to a commit it never uploaded:
    store.put(incoming_prefix("team/p", PUSH2) + "manifest.json", json.dumps(
        {"packs": [], "updates": [{"ref": "refs/heads/main", "old": shas[5], "new": "f" * 40}]}).encode())
    r = run_push_locally(store, "team/p", PUSH2)["results"][0]
    assert not r["ok"] and "not uploaded" in r["error"]


def test_wrong_object_type_in_commits_pack_is_rejected(setup):
    repo_dir, shas, store, env = setup
    packs = push(store, repo_dir, PUSH1, [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}], env=env)
    inc = incoming_prefix("team/p", PUSH1)
    # swap the packs: the data pack (trees/blobs) now claims to be the commits pack
    data, _ = store.get(inc + "data.pack")
    commits, _ = store.get(inc + "commits.pack")
    store.put(inc + "commits.pack", data)
    store.put(inc + "data.pack", commits)
    byname = {p["name"]: p for p in packs}
    byname["commits.pack"]["pieces"], byname["data.pack"]["pieces"] = (
        byname["data.pack"]["pieces"], byname["commits.pack"]["pieces"])
    store.put(inc + "manifest.json", json.dumps({"packs": packs, "updates": [
        {"ref": "refs/heads/main", "old": None, "new": shas[-1]}]}).encode())
    r = run_push_locally(store, "team/p", PUSH1)["results"][0]
    assert not r["ok"] and "verification failed" in r["error"]
    assert read_refs(store, "team/p") == {}


def test_lying_piece_boundaries_are_rejected(setup):
    repo_dir, shas, store, env = setup
    packs = push(store, repo_dir, PUSH1, [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}], env=env)
    p = packs[0]
    a, b = p["pieces"][0]
    p["pieces"][0] = [a, b + 7]
    if len(p["pieces"]) > 1:
        p["pieces"][1][0] += 7
    store.put(incoming_prefix("team/p", PUSH1) + "manifest.json", json.dumps(
        {"packs": packs, "updates": [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}]}).encode())
    r = run_push_locally(store, "team/p", PUSH1)["results"][0]
    assert not r["ok"] and "verification failed" in r["error"]


def test_upload_replaced_after_verification_is_rejected(setup, monkeypatch):
    repo_dir, shas, store, env = setup
    push(store, repo_dir, PUSH1, [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}], env=env)
    inc = incoming_prefix("team/p", PUSH1)
    real_commit = pipeline.commit

    def swap_then_commit(storage, repo, push_id):
        data, _ = storage.get(inc + "data.pack")
        storage.put(inc + "data.pack", data[:-1] + bytes([data[-1] ^ 1]))  # client overwrites
        return real_commit(storage, repo, push_id)

    monkeypatch.setattr(pipeline, "commit", swap_then_commit)
    r = run_push_locally(store, "team/p", PUSH1)["results"][0]
    assert not r["ok"] and "changed after it was verified" in r["error"]


def test_missing_parent_is_rejected(setup):
    repo_dir, shas, store, env = setup
    # upload only the last commit's objects, as if the remote already had the rest
    push(store, repo_dir, PUSH1, [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}],
         have=[shas[-2]], env=env)
    r = run_push_locally(store, "team/p", PUSH1)["results"][0]
    assert not r["ok"] and "parent" in r["error"]


def test_compaction_merges_small_packs(setup, monkeypatch):
    repo_dir, shas, store, env = setup
    monkeypatch.setattr(pipeline, "COMPACT_MIN_PACKS", 1000)  # don't auto-compact during pushes
    prev = None
    for i, pid in enumerate([PUSH1, PUSH2, PUSH3]):
        new = shas[4 * i + 3]
        push(store, repo_dir, pid, [{"ref": "refs/heads/main", "old": prev, "new": new}],
             have=[prev] if prev else [], env=env)
        assert run_push_locally(store, "team/p", pid)["results"][0]["ok"]
        prev = new
    before = read_packs(store, "team/p")[0]["packs"]
    assert len(before) == 6
    monkeypatch.setattr(pipeline, "COMPACT_MIN_PACKS", 4)
    out = compact(store, "team/p", at=1000.0)
    assert out["merged"] == 6
    m = read_packs(store, "team/p")[0]
    assert len(m["packs"]) == 1
    assert sorted(m["packs"][0]["contains"]) == sorted(p["name"] for p in before)
    # retired packs stay for the grace period (a client may be downloading them), then go
    assert all(store.exists("team/p/packs/%s.pack" % p["name"]) for p in before)
    compact(store, "team/p", at=1000.0 + pipeline.RETIRE_GRACE_SECONDS + 1)
    assert not any(store.exists("team/p/packs/%s.pack" % p["name"]) for p in before)
    assert read_packs(store, "team/p")[0]["retired"] == []
