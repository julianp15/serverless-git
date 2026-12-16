"""Same rules against the S3 backend (moto: an in-memory fake S3, no real AWS)."""

import importlib.util
import os
import threading

import boto3
import pytest
from moto import mock_aws

from s3l.repo import read_refs, update_ref
from s3l.storage import PreconditionFailed, S3Storage

A, B, C = ("a" * 40, "b" * 40, "c" * 40)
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
    s3.put("r/commits/" + A, b"")
    s3.put("r/commits/" + B, A.encode())
    s3.put("r/commits/" + C, A.encode())
    update_ref(s3, "r", "refs/heads/main", None, A)
    _, etag = s3.get("r/refs/heads/main")

    # Both writers read the same ETag, then both try to swap it.
    outcomes = []
    barrier = threading.Barrier(2)

    def cas(new):
        barrier.wait()
        try:
            s3.put("r/refs/heads/main", (new + "\n").encode(), if_match=etag)
            outcomes.append(("won", new))
        except PreconditionFailed:
            outcomes.append(("lost", new))

    ts = [threading.Thread(target=cas, args=(x,)) for x in (B, C)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    won = [n for o, n in outcomes if o == "won"]
    assert len(won) == 1
    assert read_refs(s3, "r")["refs/heads/main"][0] == won[0]


def test_lambda_handler(s3, monkeypatch):
    monkeypatch.setenv("BUCKET", "git-bucket")
    spec = importlib.util.spec_from_file_location("handler", os.path.join(ROOT, "lambda", "handler.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    s3.put("team/proj/commits/" + A, b"")
    s3.put("team/proj/commits/" + B, A.encode())
    event = {"repo": "team/proj", "updates": [{"ref": "refs/heads/main", "old": None, "new": A}]}
    assert mod.handler(event, storage=s3)["results"][0]["ok"]

    event["updates"][0].update(old=A, new=B)
    assert mod.handler(event, storage=s3)["results"][0]["ok"]
    # replaying the same request is now stale
    r = mod.handler(event, storage=s3)["results"][0]
    assert not r["ok"] and "stale" in r["error"]

    assert "error" in mod.handler({"repo": "../etc", "updates": []}, storage=s3)
