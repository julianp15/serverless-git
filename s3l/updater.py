"""How the client asks for ref updates.

``S3L_REF_UPDATER`` picks the path:
  * ``lambda:<function-name>`` - invoke the deployed Lambda (production path).
  * ``local``                  - run the same update code in-process (offline/tests).
Default: ``local`` when ``S3L_LOCAL_ROOT`` is set, otherwise ``lambda:s3l-ref-updater``.
"""

from __future__ import annotations

import json
import os
from typing import List

from .repo import apply_updates
from .storage import Storage


def default_updater_spec() -> str:
    spec = os.environ.get("S3L_REF_UPDATER")
    if spec:
        return spec
    return "local" if os.environ.get("S3L_LOCAL_ROOT") else "lambda:s3l-ref-updater"


def request_updates(storage: Storage, bucket: str, repo: str, updates: List[dict]) -> List[dict]:
    spec = default_updater_spec()
    if spec == "local":
        return apply_updates(storage, repo, updates)
    if spec.startswith("lambda:"):
        import boto3

        fn = spec[len("lambda:") :]
        resp = boto3.client("lambda").invoke(
            FunctionName=fn,
            Payload=json.dumps({"bucket": bucket, "repo": repo, "updates": updates}).encode(),
        )
        body = json.loads(resp["Payload"].read())
        if resp.get("FunctionError") or "results" not in body:
            msg = body.get("errorMessage") or body.get("error") or "lambda error"
            return [{"ref": u["ref"], "ok": False, "error": msg} for u in updates]
        return body["results"]
    raise ValueError("unknown S3L_REF_UPDATER: %r" % spec)
