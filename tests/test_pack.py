"""The pure-Python pack reader against packs made by real git."""

import io
import os
import subprocess

import pytest

from s3l.helper import pack_to_file, plan_pieces
from s3l.pack import COMMIT, PackError, concat_packs, iter_objects, parse_commit, parse_header
from tests.conftest import isolated_git_env, make_history, run


@pytest.fixture
def history(tmp_path):
    env = isolated_git_env(tmp_path)
    shas = make_history(tmp_path / "r", 30, env)
    return tmp_path / "r", shas


def build(repo, tmp_path, objects, name, no_deltas):
    old = os.getcwd()
    os.chdir(repo)
    try:
        path = str(tmp_path / name)
        pack_to_file(objects, path, no_deltas=no_deltas)
        pieces = plan_pieces(path, 500)
    finally:
        os.chdir(old)
    return path, pieces


def read_range(path, start, end):
    with open(path, "rb") as f:
        f.seek(start)
        return list(iter_objects(io.BytesIO(f.read(end - start)), start, end))


def test_commits_pack_ids_and_parents_match_git(history, tmp_path):
    repo, shas = history
    path, pieces = build(repo, tmp_path, shas, "c.pack", no_deltas=True)
    assert len(pieces) > 1
    found = {}
    for start, end in pieces:
        for obj in read_range(path, start, end):
            assert obj.type == COMMIT and obj.base_offset is None
            found[obj.sha] = parse_commit(obj.data)["parents"]
    assert set(found) == set(shas)
    for i, s in enumerate(shas):
        assert found[s] == ([shas[i - 1]] if i else [])


def test_data_pack_with_deltas_reads_piece_by_piece(history, tmp_path):
    repo, shas = history
    objs = [l for l in run(repo, "git", "rev-list", "--objects", shas[-1]).splitlines()
            if l.split()[0] not in set(shas)]
    path, pieces = build(repo, tmp_path, objs, "d.pack", no_deltas=False)
    total = sum(len(read_range(path, s, e)) for s, e in pieces)
    with open(path, "rb") as f:
        assert total == parse_header(f.read(12)) == len(objs)
    assert any(o.base_offset or o.base_ref for s, e in pieces for o in read_range(path, s, e)), \
        "expected git to delta-compress the file versions"


def test_piece_not_on_object_boundary_is_rejected(history, tmp_path):
    repo, shas = history
    path, pieces = build(repo, tmp_path, shas, "c.pack", no_deltas=True)
    start, end = pieces[0]
    with pytest.raises(PackError):
        read_range(path, start + 3, end)
    with pytest.raises(PackError):
        read_range(path, start, end - 5)


def test_concat_packs_is_a_valid_pack(history, tmp_path):
    repo, shas = history
    a, _ = build(repo, tmp_path, shas[:10], "a.pack", no_deltas=True)
    b, _ = build(repo, tmp_path, shas[5:], "b.pack", no_deltas=True)  # overlaps a
    srcs = [open(a, "rb"), open(b, "rb")]
    for s in srcs:
        s.seek(12)
    counts = [10, 25]
    with open(tmp_path / "m.pack", "wb") as out:
        concat_packs(srcs, counts, out)
    [s.close() for s in srcs]
    empty = tmp_path / "empty"
    empty.mkdir()
    run(empty, "git", "init", "-q")
    with open(tmp_path / "m.pack", "rb") as f:
        subprocess.run(["git", "index-pack", "--stdin"], cwd=empty, stdin=f, check=True,
                       stdout=subprocess.DEVNULL)
    assert run(empty, "git", "cat-file", "-t", shas[-1]) == "commit"
