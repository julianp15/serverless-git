"""How the client asks the server to verify a push and move the refs.

``S3L_PUSH_RUNNER`` picks the path:
  * ``sfn:<state-machine-arn>`` - start the deployed Step Functions state machine
                                  and wait for it (production path).
  * ``local``                   - run the same steps in-process (offline/tests).
Default: ``local`` when ``S3L_LOCAL_ROOT`` is set, otherwise the ARN must be given.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from typing import List

from .pipeline import run_push_locally
from .storage import Storage


def runner_spec() -> str:
    spec = os.environ.get("S3L_PUSH_RUNNER")
    if spec:
        return spec
    if os.environ.get("S3L_LOCAL_ROOT"):
        return "local"
    raise SystemExit("s3l: set S3L_PUSH_RUNNER=sfn:<state machine ARN> (see README)")


def _count(n: int, one: str, many: str = "") -> str:
    return "%d %s" % (n, one if n == 1 else (many or one + "s"))


def _fail(updates: List[dict], msg: str) -> List[dict]:
    return [{"ref": u["ref"], "ok": False, "error": msg} for u in updates]


def run_push(storage: Storage, repo: str, push_id: str, updates: List[dict]) -> List[dict]:
    spec = runner_spec()
    if spec == "local":
        out = run_push_locally(storage, repo, push_id)
    elif spec.startswith("sfn:"):
        out = _run_sfn(spec[len("sfn:"):], repo, push_id)
    else:
        raise ValueError("unknown S3L_PUSH_RUNNER: %r" % spec)
    if "results" not in out:
        return _fail(updates, out.get("error") or "push failed")
    if all(r["ok"] for r in out["results"]) and "pieces" in out:
        sys.stderr.write("s3l: verified %s in parallel (%s); moved %s in one write\n" % (
            _count(out["pieces"], "piece"), _count(out["commits"], "new commit"),
            _count(len(out["results"]), "branch", "branches")))
    return out["results"]


def _run_sfn(arn: str, repo: str, push_id: str, timeout: float = 3600) -> dict:
    import boto3

    sfn = boto3.client("stepfunctions")
    ex = sfn.start_execution(
        stateMachineArn=arn,
        # Execution names: max 80 chars of [A-Za-z0-9_-]; push_id is 32 hex chars.
        name="%s-%s" % (re.sub(r"[^A-Za-z0-9_-]", "_", repo)[:40], push_id),
        input=json.dumps({"repo": repo, "push_id": push_id}),
    )
    deadline, delay = time.time() + timeout, 0.5
    while time.time() < deadline:
        d = sfn.describe_execution(executionArn=ex["executionArn"])
        if d["status"] == "SUCCEEDED":
            return json.loads(d["output"])
        if d["status"] in ("FAILED", "TIMED_OUT", "ABORTED"):
            return {"error": "push pipeline %s: %s %s" % (
                d["status"].lower(), d.get("error", ""), d.get("cause", "")[:500])}
        time.sleep(delay)
        delay = min(delay * 1.5, 5)
    return {"error": "timed out waiting for the push pipeline"}
