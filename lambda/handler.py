"""AWS Lambda entry points for the push pipeline (see s3l/pipeline.py).

One code bundle, four handlers, each wired up in template.yaml:

  plan_handler     {"repo", "push_id"}            -> {"tasks_key", "pieces", ...}
  verify_handler   one task from tasks.json        -> {"ok", "objects"}
  commit_handler   {"repo", "push_id"}            -> {"results": [...], "compact": bool}
  compact_handler  {"repo"}                       -> {"merged", "deleted"}

These are the ONLY writers of refs, the commit graph and published packs.
The bucket comes from the BUCKET env var, never from the event.
"""

import os

from s3l import pipeline
from s3l.storage import S3Storage

_storage = None


def _get_storage(storage=None):
    global _storage
    if storage is not None:
        return storage
    if _storage is None:
        _storage = S3Storage(os.environ["BUCKET"])
    return _storage


def plan_handler(event, context=None, storage=None):
    out = pipeline.plan(_get_storage(storage), event.get("repo", ""), event.get("push_id", ""))
    out["bucket"] = os.environ.get("BUCKET")  # for the Distributed Map's ItemReader
    return out


def verify_handler(event, context=None, storage=None):
    return pipeline.verify_piece(_get_storage(storage), event)


def commit_handler(event, context=None, storage=None):
    return pipeline.commit(_get_storage(storage), event.get("repo", ""), event.get("push_id", ""))


def compact_handler(event, context=None, storage=None):
    return pipeline.compact(_get_storage(storage), event.get("repo", ""))
