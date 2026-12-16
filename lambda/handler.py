"""AWS Lambda entry point: the ONLY writer of refs.

Event:   {"repo": "team/project", "updates": [{"ref", "old", "new", "force"}]}
Returns: {"results": [{"ref", "ok", "error"}]}

The bucket comes from the BUCKET env var (set by template.yaml). Clients may
pass "bucket" too, but it must match, so one function can't be pointed at an
arbitrary bucket.
"""

import os
import re

from s3l.repo import apply_updates
from s3l.storage import S3Storage

_REPO = re.compile(r"^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$")
_storage = None


def _get_storage():
    global _storage
    if _storage is None:
        _storage = S3Storage(os.environ["BUCKET"])
    return _storage


def handler(event, context=None, storage=None):
    bucket = os.environ.get("BUCKET")
    repo = event.get("repo", "")
    if not _REPO.match(repo) or ".." in repo.split("/"):
        return {"error": "invalid repo name"}
    if event.get("bucket") and event["bucket"] != bucket:
        return {"error": "wrong bucket for this function"}
    updates = event.get("updates") or []
    if not isinstance(updates, list) or len(updates) > 100:
        return {"error": "updates must be a list of at most 100 items"}
    return {"results": apply_updates(storage or _get_storage(), repo, updates)}
