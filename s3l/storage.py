"""Object storage with conditional writes, ranged streaming reads and multipart uploads.

Two backends share one small interface:

* ``S3Storage``    - real S3 (or moto in tests). Uses S3's native conditional
                     writes: ``If-None-Match: *`` (create only) and
                     ``If-Match: <etag>`` (compare-and-swap); ``Range`` GETs that
                     stream; multipart uploads for big files; server-side copy.
* ``LocalStorage`` - a directory on disk that mimics the same semantics, so the
                     whole system can run and be tested offline.

Keys are plain strings like ``myrepo/refs.json``.
"""

from __future__ import annotations

import fcntl
import hashlib
import io
import os
import shutil
from typing import IO, List, Optional, Tuple

# S3 rejects multipart parts smaller than 5 MiB (except the last one).
MIN_PART_SIZE = 5 * 1024 * 1024
DEFAULT_PART_SIZE = 16 * 1024 * 1024


class NotFound(Exception):
    """The key does not exist."""


class PreconditionFailed(Exception):
    """A conditional write lost, or the object changed since it was checked."""


class Storage:
    def get(self, key: str) -> Tuple[bytes, str]:
        """Return (data, etag). Raises NotFound. For small objects only."""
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

    def head(self, key: str) -> Tuple[int, str]:
        """Return (size, etag). Raises NotFound."""
        raise NotImplementedError

    def open_range(
        self, key: str, start: int, end: int, *, if_match: Optional[str] = None
    ) -> IO[bytes]:
        """Stream bytes [start, end) without loading them all into memory.
        ``if_match`` fails with PreconditionFailed if the object was replaced."""
        raise NotImplementedError

    def put_file(self, key: str, fileobj: IO[bytes], *, part_size: int = DEFAULT_PART_SIZE) -> str:
        """Upload a file in parts (multipart upload on S3). Never holds more than
        one part in memory. Returns the etag."""
        raise NotImplementedError

    def download_file(self, key: str, fileobj: IO[bytes]) -> None:
        """Stream a whole object into ``fileobj``."""
        size, etag = self.head(key)
        with self.open_range(key, 0, size, if_match=etag) as src:
            shutil.copyfileobj(src, fileobj, 1024 * 1024)

    def copy(self, src: str, dst: str, *, if_match: Optional[str] = None) -> str:
        """Server-side copy. ``if_match`` guards the source."""
        raise NotImplementedError

    def delete(self, key: str) -> None:
        raise NotImplementedError

    def list(self, prefix: str) -> List[str]:
        """Return all keys starting with ``prefix`` (sorted)."""
        raise NotImplementedError

    def exists(self, key: str) -> bool:
        try:
            self.head(key)
            return True
        except NotFound:
            return False


def _etag(data: bytes) -> str:
    # Same shape as an S3 single-part ETag: quoted MD5 hex.
    return '"%s"' % hashlib.md5(data).hexdigest()


def _file_etag(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return '"%s"' % h.hexdigest()


class _Limited(io.RawIOBase):
    """Read at most ``n`` bytes from ``f``, then report EOF."""

    def __init__(self, f: IO[bytes], n: int):
        self.f, self.left = f, n

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        if self.left <= 0:
            return 0
        data = self.f.read(min(len(b), self.left))
        b[: len(data)] = data
        self.left -= len(data)
        return len(data)

    def close(self) -> None:
        self.f.close()
        super().close()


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

    def get(self, key):
        try:
            with open(self._path(key), "rb") as f:
                data = f.read()
        except FileNotFoundError:
            raise NotFound(key)
        return data, _etag(data)

    def head(self, key):
        path = self._path(key)
        if not os.path.isfile(path):
            raise NotFound(key)
        return os.path.getsize(path), _file_etag(path)

    def _write_locked(self, key, fill, *, if_match=None, if_none_match=False) -> None:
        path = self._path(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(self._lock_path, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                if if_none_match or if_match is not None:
                    try:
                        _, current = self.head(key)
                    except NotFound:
                        current = None
                    if if_none_match and current is not None:
                        raise PreconditionFailed(key)
                    if if_match is not None and current != if_match:
                        raise PreconditionFailed(key)
                tmp = "%s.tmp-%d" % (path, os.getpid())
                with open(tmp, "wb") as f:
                    fill(f)
                os.replace(tmp, path)  # atomic rename
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def put(self, key, data, *, if_match=None, if_none_match=False):
        self._write_locked(key, lambda f: f.write(data), if_match=if_match, if_none_match=if_none_match)
        return _etag(data)

    def open_range(self, key, start, end, *, if_match=None):
        path = self._path(key)
        try:
            f = open(path, "rb")
        except FileNotFoundError:
            raise NotFound(key)
        if if_match is not None and _file_etag(path) != if_match:
            f.close()
            raise PreconditionFailed(key)
        f.seek(start)
        return io.BufferedReader(_Limited(f, end - start))

    def put_file(self, key, fileobj, *, part_size=DEFAULT_PART_SIZE):
        # Same streaming behaviour as multipart: copy one part at a time.
        def fill(out):
            for part in iter(lambda: fileobj.read(part_size), b""):
                out.write(part)

        self._write_locked(key, fill)
        return self.head(key)[1]

    def copy(self, src, dst, *, if_match=None):
        def fill(out):
            with self.open_range(src, 0, self.head(src)[0], if_match=if_match) as f:
                shutil.copyfileobj(f, out, 1024 * 1024)

        self._write_locked(dst, fill)
        return self.head(dst)[1]

    def delete(self, key):
        try:
            os.remove(self._path(key))
        except FileNotFoundError:
            pass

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

    @staticmethod
    def _code(e) -> str:
        return str(e.response.get("Error", {}).get("Code"))

    def get(self, key):
        try:
            r = self.s3.get_object(Bucket=self.bucket, Key=key)
        except self.s3.exceptions.NoSuchKey:
            raise NotFound(key)
        return r["Body"].read(), r["ETag"]

    def head(self, key):
        from botocore.exceptions import ClientError

        try:
            r = self.s3.head_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if self._code(e) in ("404", "NoSuchKey", "NotFound"):
                raise NotFound(key)
            raise
        return r["ContentLength"], r["ETag"]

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
            # 412 PreconditionFailed: condition false.
            # 409 ConditionalRequestConflict: a concurrent conditional write won.
            if self._code(e) in ("PreconditionFailed", "ConditionalRequestConflict"):
                raise PreconditionFailed(key)
            raise
        return r["ETag"]

    def open_range(self, key, start, end, *, if_match=None):
        from botocore.exceptions import ClientError

        if end <= start:
            return io.BytesIO(b"")
        kwargs = {"Bucket": self.bucket, "Key": key, "Range": "bytes=%d-%d" % (start, end - 1)}
        if if_match is not None:
            kwargs["IfMatch"] = if_match
        try:
            r = self.s3.get_object(**kwargs)
        except self.s3.exceptions.NoSuchKey:
            raise NotFound(key)
        except ClientError as e:
            if self._code(e) in ("PreconditionFailed", "412"):
                raise PreconditionFailed(key)
            raise
        return r["Body"]  # botocore StreamingBody: read(n) streams from the socket

    def put_file(self, key, fileobj, *, part_size=DEFAULT_PART_SIZE):
        part_size = max(part_size, MIN_PART_SIZE)
        first = fileobj.read(part_size)
        if len(first) < part_size:  # small: one plain PUT
            return self.put(key, first)
        mpu = self.s3.create_multipart_upload(Bucket=self.bucket, Key=key)
        uid = mpu["UploadId"]
        parts = []
        try:
            data, n = first, 1
            while data:
                r = self.s3.upload_part(
                    Bucket=self.bucket, Key=key, UploadId=uid, PartNumber=n, Body=data
                )
                parts.append({"PartNumber": n, "ETag": r["ETag"]})
                data, n = fileobj.read(part_size), n + 1
            r = self.s3.complete_multipart_upload(
                Bucket=self.bucket, Key=key, UploadId=uid, MultipartUpload={"Parts": parts}
            )
        except BaseException:
            self.s3.abort_multipart_upload(Bucket=self.bucket, Key=key, UploadId=uid)
            raise
        return r["ETag"]

    def copy(self, src, dst, *, if_match=None):
        from botocore.exceptions import ClientError

        size, etag = self.head(src)
        if if_match is not None and etag != if_match:
            raise PreconditionFailed(src)
        if size <= DEFAULT_PART_SIZE * 64:  # up to 1 GiB: one CopyObject call
            kwargs = {"Bucket": self.bucket, "Key": dst, "CopySource": {"Bucket": self.bucket, "Key": src}}
            if if_match is not None:
                kwargs["CopySourceIfMatch"] = if_match
            try:
                return self.s3.copy_object(**kwargs)["CopyObjectResult"]["ETag"]
            except ClientError as e:
                if self._code(e) in ("PreconditionFailed", "412"):
                    raise PreconditionFailed(src)
                raise
        # Bigger (CopyObject stops at 5 GiB): multipart copy, still server-side.
        part = 512 * 1024 * 1024
        mpu = self.s3.create_multipart_upload(Bucket=self.bucket, Key=dst)
        uid, parts = mpu["UploadId"], []
        try:
            for n, start in enumerate(range(0, size, part), 1):
                r = self.s3.upload_part_copy(
                    Bucket=self.bucket, Key=dst, UploadId=uid, PartNumber=n,
                    CopySource={"Bucket": self.bucket, "Key": src},
                    CopySourceRange="bytes=%d-%d" % (start, min(start + part, size) - 1),
                    CopySourceIfMatch=etag,
                )
                parts.append({"PartNumber": n, "ETag": r["CopyPartResult"]["ETag"]})
            r = self.s3.complete_multipart_upload(
                Bucket=self.bucket, Key=dst, UploadId=uid, MultipartUpload={"Parts": parts}
            )
        except BaseException:
            self.s3.abort_multipart_upload(Bucket=self.bucket, Key=dst, UploadId=uid)
            raise
        return r["ETag"]

    def delete(self, key):
        self.s3.delete_object(Bucket=self.bucket, Key=key)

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
