"""Object storage with conditional writes.

Two backends share one small interface:

* ``S3Storage``    - real S3 (or moto in tests). Uses S3's native conditional
                     writes: ``If-None-Match: *`` (create only) and
                     ``If-Match: <etag>`` (compare-and-swap).
* ``LocalStorage`` - a directory on disk that mimics the same semantics, so the
                     whole system can run and be tested offline.

Keys are plain strings like ``myrepo/refs/heads/main``.
"""

from __future__ import annotations

import fcntl
import hashlib
import os
from typing import List, Optional, Tuple


class NotFound(Exception):
    """The key does not exist."""


class PreconditionFailed(Exception):
    """A conditional write lost: the object changed (or already exists)."""


class Storage:
    def get(self, key: str) -> Tuple[bytes, str]:
        """Return (data, etag). Raises NotFound."""
        raise NotImplementedError

    def put(
        self,
        key: str,
        data: bytes,
        *,
        if_match: Optional[str] = None,
        if_none_match: bool = False,
    ) -> str:
        """Write ``data``; return the new etag.

        ``if_match``      - only write if the current etag equals this.
        ``if_none_match`` - only write if the key does not exist yet.
        Raises PreconditionFailed when a condition is not met.
        """
        raise NotImplementedError

    def list(self, prefix: str) -> List[str]:
        """Return all keys starting with ``prefix`` (sorted)."""
        raise NotImplementedError

    def exists(self, key: str) -> bool:
        try:
            self.get(key)
            return True
        except NotFound:
            return False


def _etag(data: bytes) -> str:
    # Same shape as an S3 single-part ETag: quoted MD5 hex.
    return '"%s"' % hashlib.md5(data).hexdigest()


class LocalStorage(Storage):
    """Filesystem backend. A per-bucket lock file makes check-then-write atomic,
    which is what S3 guarantees server-side for conditional PUTs."""

    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        self._lock_path = os.path.join(self.root, ".s3l-lock")

    def _path(self, key: str) -> str:
        if key.startswith("/") or ".." in key.split("/"):
            raise ValueError("bad key: %r" % key)
        return os.path.join(self.root, *key.split("/"))

    def get(self, key: str) -> Tuple[bytes, str]:
        try:
            with open(self._path(key), "rb") as f:
                data = f.read()
        except FileNotFoundError:
            raise NotFound(key)
        return data, _etag(data)

    def put(self, key, data, *, if_match=None, if_none_match=False):
        path = self._path(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(self._lock_path, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                if if_none_match or if_match is not None:
                    try:
                        _, current = self.get(key)
                    except NotFound:
                        current = None
                    if if_none_match and current is not None:
                        raise PreconditionFailed(key)
                    if if_match is not None and current != if_match:
                        raise PreconditionFailed(key)
                tmp = "%s.tmp-%d" % (path, os.getpid())
                with open(tmp, "wb") as f:
                    f.write(data)
                os.replace(tmp, path)  # atomic rename
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
        return _etag(data)

    def list(self, prefix):
        out = []
        for dirpath, _, files in os.walk(self.root):
            for name in files:
                if name == ".s3l-lock" or ".tmp-" in name:
                    continue
                full = os.path.join(dirpath, name)
                key = os.path.relpath(full, self.root).replace(os.sep, "/")
                if key.startswith(prefix):
                    out.append(key)
        return sorted(out)


class S3Storage(Storage):
    def __init__(self, bucket: str, client=None):
        if client is None:
            import boto3

            client = boto3.client("s3")
        self.bucket = bucket
        self.s3 = client

    def get(self, key):
        try:
            r = self.s3.get_object(Bucket=self.bucket, Key=key)
        except self.s3.exceptions.NoSuchKey:
            raise NotFound(key)
        return r["Body"].read(), r["ETag"]

    def put(self, key, data, *, if_match=None, if_none_match=False):
        from botocore.exceptions import ClientError

        kwargs = {"Bucket": self.bucket, "Key": key, "Body": data}
        if if_match is not None:
            kwargs["IfMatch"] = if_match
        if if_none_match:
            kwargs["IfNoneMatch"] = "*"
        try:
            r = self.s3.put_object(**kwargs)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            # 412 PreconditionFailed: condition false.
            # 409 ConditionalRequestConflict: a concurrent conditional write won.
            if code in ("PreconditionFailed", "ConditionalRequestConflict"):
                raise PreconditionFailed(key)
            raise
        return r["ETag"]

    def list(self, prefix):
        keys = []
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(o["Key"] for o in page.get("Contents", []))
        return sorted(keys)


def storage_for_bucket(bucket: str) -> Storage:
    """Pick a backend. ``S3L_LOCAL_ROOT=/some/dir`` maps bucket -> /some/dir/<bucket>."""
    local_root = os.environ.get("S3L_LOCAL_ROOT")
    if local_root:
        return LocalStorage(os.path.join(local_root, bucket))
    return S3Storage(bucket)
