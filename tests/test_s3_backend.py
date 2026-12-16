"""Against the S3 backend (moto: an in-memory fake S3, no real AWS)."""

import importlib.util
import io
import json
import os
import threading

import boto3
import pytest
from moto import mock_aws

from s3l.pipeline import incoming_prefix
from s3l.repo import read_refs
from s3l.storage import MIN_PART_SIZE, PreconditionFailed, S3Storage
from tests.conftest import build_push, isolated_git_env, make_history

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def s3(monkeypatch):
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="git-bucket")
        yield S3Storage("git-bucket", client)


def test_s3_conditional_writes(s3):
    etag = s3.put("k", b"1", if_none_match=True)
    with pytest.raises(PreconditionFailed):
        s3.put("k", b"x", if_none_match=True)
    with pytest.raises(PreconditionFailed):
        s3.put("k", b"x", if_match='"stale"')
    s3.put("k", b"2", if_match=etag)
    assert s3.get("k")[0] == b"2"
    assert s3.list("k") == ["k"]


def test_s3_race_exactly_one_wins(s3):
    etag = s3.put("refs.json", b"A")
    outcomes = []
    barrier = threading.Barrier(2)

    def cas(new):
        barrier.wait()
        try:
            s3.put("refs.json", new, if_match=etag)
            outcomes.append(("won", new))
        except PreconditionFailed:
            outcomes.append(("lost", new))

    ts = [threading.Thread(target=cas, args=(x,)) for x in (b"B", b"C")]
    [t.start() for t in ts]
    [t.join() for t in ts]
    won = [n for o, n in outcomes if o == "won"]
    assert len(won) == 1 and s3.get("refs.json")[0] == won[0]


def test_multipart_upload_ranged_read_and_guarded_copy(s3):
    """Big files go up in parts, never all in memory; reads stream byte ranges."""
    data = os.urandom(2 * MIN_PART_SIZE + 12345)
    etag = s3.put_file("big", io.BytesIO(data), part_size=MIN_PART_SIZE)
    assert etag.endswith('-3"')  # S3's marker for a 3-part multipart upload
    assert s3.head("big") == (len(data), etag)
    with s3.open_range("big", MIN_PART_SIZE - 10, MIN_PART_SIZE + 10, if_match=etag) as f:
        assert f.read() == data[MIN_PART_SIZE - 10: MIN_PART_SIZE + 10]
    s3.copy("big", "big2", if_match=etag)
    with pytest.raises(PreconditionFailed):
        s3.copy("big", "big3", if_match='"stale"')
    with pytest.raises(PreconditionFailed):
        s3.open_range("big", 0, 10, if_match='"stale"')
    out = io.BytesIO()
    s3.download_file("big2", out)
    assert out.getvalue() == data


def _handlers():
    spec = importlib.util.spec_from_file_location("handler", os.path.join(ROOT, "lambda", "handler.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_pipeline_through_lambda_handlers(s3, tmp_path, monkeypatch):
    """What the Step Functions state machine does, calling the real handlers."""
    monkeypatch.setenv("BUCKET", "git-bucket")
    h = _handlers()
    env = isolated_git_env(tmp_path)
    shas = make_history(tmp_path / "r", 8, env)
    push_id = "a" * 32
    packs = build_push(tmp_path / "r", s3, "team/proj", push_id, [shas[-1]], env=env)
    updates = [{"ref": "refs/heads/main", "old": None, "new": shas[-1]}]
    s3.put(incoming_prefix("team/proj", push_id) + "manifest.json",
           json.dumps({"packs": packs, "updates": updates}).encode())

    planned = h.plan_handler({"repo": "team/proj", "push_id": push_id}, storage=s3)
    assert planned["bucket"] == "git-bucket" and planned["pieces"] > 2
    tasks = json.loads(s3.get(planned["tasks_key"])[0])  # what the Distributed Map reads
    assert all(h.verify_handler(t, storage=s3)["ok"] for t in tasks)
    out = h.commit_handler({"repo": "team/proj", "push_id": push_id}, storage=s3)
    assert out["repo"] == "team/proj" and out["results"][0]["ok"], out
    assert read_refs(s3, "team/proj") == {"refs/heads/main": shas[-1]}

    # replaying the same push is now stale
    out = h.commit_handler({"repo": "team/proj", "push_id": push_id}, storage=s3)
    assert "stale" in out["results"][0]["error"]
    with pytest.raises(Exception):
        h.plan_handler({"repo": "../etc", "push_id": push_id}, storage=s3)
