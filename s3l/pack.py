"""Streaming reader for Git packfiles (format v2), with no `git` binary needed.

Used server-side (inside Lambda, which has no git) to:

* verify a *piece* of a pack - a byte range that starts and ends on object
  boundaries - without reading the rest of the pack, and without holding any
  object fully in memory (objects are inflated in 1 MiB steps);
* recompute commit ids from the raw commit bytes, so the commit graph the
  server builds can't be forged by the client;
* concatenate small packs into one (compaction).

Pack layout: "PACK" | version (4 bytes) | object count (4 bytes) | objects... | SHA-1 trailer.
Each object: a varint header (type + inflated size), then for OFS_DELTA a
negative offset to its base, for REF_DELTA a 20-byte base id, then a zlib stream.
"""

from __future__ import annotations

import hashlib
import zlib
from typing import IO, Callable, Dict, Iterator, List, Optional

HEADER_SIZE = 12
TRAILER_SIZE = 20

COMMIT, TREE, BLOB, TAG, OFS_DELTA, REF_DELTA = 1, 2, 3, 4, 6, 7
TYPE_NAMES = {COMMIT: "commit", TREE: "tree", BLOB: "blob", TAG: "tag"}

# A commit object bigger than this is rejected (real ones are a few hundred bytes).
MAX_COMMIT_SIZE = 16 * 1024 * 1024
_CHUNK = 64 * 1024
_OUT = 1024 * 1024


class PackError(Exception):
    """The bytes are not a well-formed pack (or not the piece they claim to be)."""


def parse_header(data: bytes) -> int:
    """Validate the 12-byte pack header; return the object count."""
    if len(data) < HEADER_SIZE or data[:4] != b"PACK":
        raise PackError("not a pack file")
    version = int.from_bytes(data[4:8], "big")
    if version != 2:
        raise PackError("unsupported pack version %d" % version)
    return int.from_bytes(data[8:12], "big")


def make_header(count: int) -> bytes:
    return b"PACK" + (2).to_bytes(4, "big") + count.to_bytes(4, "big")


class _Reader:
    """Byte reader over a stream that knows its absolute pack offset."""

    def __init__(self, stream: IO[bytes], offset: int):
        self.f = stream
        self.pos = offset
        self.buf = b""

    def _chunk(self) -> bytes:
        if self.buf:
            data, self.buf = self.buf, b""
            return data
        return self.f.read(_CHUNK)

    def at_eof(self) -> bool:
        if not self.buf:
            self.buf = self.f.read(_CHUNK)
        return not self.buf

    def byte(self) -> int:
        return self.exact(1)[0]

    def exact(self, n: int) -> bytes:
        out = b""
        while len(out) < n:
            data = self._chunk()
            if not data:
                raise PackError("truncated at offset %d" % (self.pos + len(out)))
            need = n - len(out)
            out += data[:need]
            self.buf = data[need:]
        self.pos += n
        return out

    def inflate(self, expected: int, sink: Optional[Callable[[bytes], None]]) -> None:
        """Inflate one zlib stream; check it yields exactly ``expected`` bytes."""
        d = zlib.decompressobj()
        total = 0
        pending = b""
        while not d.eof:
            if d.unconsumed_tail:
                data = d.unconsumed_tail
            else:
                data = self._chunk()
                if not data:
                    raise PackError("truncated object data at offset %d" % self.pos)
                self.pos += len(data)
            try:
                out = d.decompress(data, _OUT)
            except zlib.error as e:
                raise PackError("bad zlib data near offset %d: %s" % (self.pos, e))
            total += len(out)
            if total > expected:
                raise PackError("object larger than its header says near offset %d" % self.pos)
            if sink is not None and out:
                sink(out)
            pending = d.unused_data
        # Bytes after the end of this zlib stream belong to the next object.
        self.pos -= len(pending)
        self.buf = pending + self.buf
        if total != expected:
            raise PackError("object size mismatch near offset %d" % self.pos)


class PackObject:
    __slots__ = ("offset", "type", "size", "sha", "base_offset", "base_ref", "data")

    def __init__(self, offset: int, type_: int, size: int):
        self.offset, self.type, self.size = offset, type_, size
        self.sha: Optional[str] = None  # set for whole (non-delta) objects
        self.base_offset: Optional[int] = None  # OFS_DELTA
        self.base_ref: Optional[str] = None  # REF_DELTA
        self.data: Optional[bytes] = None  # kept for commits only


def iter_objects(stream: IO[bytes], start: int, end: int) -> Iterator[PackObject]:
    """Yield every object in the byte range [start, end) of a pack.

    The range must start and end exactly on object boundaries; anything else
    raises PackError. Whole objects get their id computed; commit bodies are kept.
    """
    r = _Reader(stream, start)
    while r.pos < end:
        offset = r.pos
        c = r.byte()
        type_ = (c >> 4) & 7
        size = c & 15
        shift = 4
        while c & 0x80:
            c = r.byte()
            size |= (c & 0x7F) << shift
            shift += 7
        obj = PackObject(offset, type_, size)

        if type_ == OFS_DELTA:
            c = r.byte()
            back = c & 0x7F
            while c & 0x80:
                c = r.byte()
                back = ((back + 1) << 7) | (c & 0x7F)
            obj.base_offset = offset - back
            if back <= 0 or obj.base_offset < HEADER_SIZE:
                raise PackError("delta at %d points outside the pack" % offset)
            r.inflate(size, None)
        elif type_ == REF_DELTA:
            obj.base_ref = r.exact(20).hex()
            r.inflate(size, None)
        elif type_ in TYPE_NAMES:
            h = hashlib.sha1(b"%s %d\x00" % (TYPE_NAMES[type_].encode(), size))
            keep: List[bytes] = []
            if type_ == COMMIT:
                if size > MAX_COMMIT_SIZE:
                    raise PackError("commit at %d is too large" % offset)

                def sink(b: bytes) -> None:
                    h.update(b)
                    keep.append(b)

                r.inflate(size, sink)
                obj.data = b"".join(keep)
            else:
                r.inflate(size, h.update)
            obj.sha = h.hexdigest()
        else:
            raise PackError("unknown object type %d at offset %d" % (type_, offset))

        if r.pos > end:
            raise PackError("object at %d runs past the end of its piece" % offset)
        yield obj
    if r.pos != end:
        raise PackError("piece does not end on an object boundary")


def parse_commit(data: bytes) -> Dict[str, object]:
    """Read the tree and parents out of a raw commit object."""
    header = data.split(b"\n\n", 1)[0].decode("utf-8", "replace").split("\n")
    if not header or not header[0].startswith("tree "):
        raise PackError("commit does not start with a tree line")
    tree = header[0][5:]
    parents = [line[7:] for line in header[1:] if line.startswith("parent ")]
    for sha in [tree] + parents:
        if len(sha) != 40 or any(ch not in "0123456789abcdef" for ch in sha):
            raise PackError("malformed id in commit header")
    return {"tree": tree, "parents": parents}


def concat_packs(sources: List[IO[bytes]], counts: List[int], out: IO[bytes]) -> str:
    """Join packs into one. Each source must be positioned just after its 12-byte
    header and yield the objects followed by its 20-byte trailer.

    This is valid because OFS_DELTA offsets are *relative*, so they stay correct
    when a whole pack is moved; REF_DELTA bases are by id. Returns the new pack's id.
    """
    h = hashlib.sha1()

    def write(b: bytes) -> None:
        h.update(b)
        out.write(b)

    write(make_header(sum(counts)))
    for src in sources:
        tail = b""  # hold back the last 20 bytes: that's the old trailer
        for block in iter(lambda: src.read(1024 * 1024), b""):
            tail += block
            if len(tail) > TRAILER_SIZE:
                write(tail[:-TRAILER_SIZE])
                tail = tail[-TRAILER_SIZE:]
        if len(tail) != TRAILER_SIZE:
            raise PackError("pack shorter than its trailer")
    digest = h.digest()
    out.write(digest)
    return digest.hex()
