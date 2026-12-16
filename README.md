# serverless-git

**An experiment to push AWS Lambda to its limits**, by building something Lambda
seems badly suited for: **Git hosting with no servers.** Repo data lives in S3, and
reads go straight to S3. Pushes are checked by a **Step Functions pipeline of
small Lambdas**. It splits each push into pieces, verifies them in parallel, and
then moves all the branches in one **S3 conditional write**. Two pushes at the
same moment can't overwrite each other, and no database or lock service is
needed.

```sh
git clone s3l://my-bucket/team/project
git push origin main
```

This isn't meant to replace GitHub. The point is to see how far small, short-lived
functions can go on a job that needs big uploads, long checks and safe concurrent
writes (see [How we got around Lambda's limits](#how-we-got-around-lambdas-limits)).
It's a skeleton, not a product. It works end to end against a local
filesystem backend and a fake S3 (moto). It has **not** been deployed to AWS.

![Demo: Alice pushes and her push is verified in 9 pieces, Bob clones, Bob's out-of-date push is refused, then he rebases and pushes](docs/demo.gif)

<sub>Recorded with [VHS](https://github.com/charmbracelet/vhs) against the local backend: `DEMO=/tmp/s3l-demo docs/demo/setup.sh && DEMO=/tmp/s3l-demo vhs docs/demo/demo.tape`</sub>

## How we got around Lambda's limits

Version 0.1 worked, but each piece had a ceiling. This table lists each old
limit and what replaced it. The rest of this README describes the current design.

| # | Old limit (v0.1) | Why it was a problem | What we did (v0.2) |
|---|---|---|---|
| 1 | **The fast-forward check made one S3 read per commit.** The Lambda walked a `commits/<sha>` file per commit. | A push 50,000 commits ahead of the remote meant 50,000 GETs, and Lambda stops after 15 minutes. | **Commit graph in shards, with generation numbers** (`s3l/graph.py`). All commits live in at most 256 files (`graph/<first 2 hex>.json`), cached once loaded, so any check costs **≤ 256 GETs** whatever the history length. Each commit stores its *generation* (1 + highest parent's). The walk skips any commit whose generation isn't above the target's, so unrelated history is never visited. Test: 20,000 commits apart, ≤ 256 reads. |
| 2 | **The commit history was trusted.** Clients wrote their own `commits/<sha>` parent lists. | A client with push access could fake ancestry, for example to make a force-push look like a fast-forward. | **The server parses and hashes the commits itself** (`s3l/pack.py`, pure Python, no git binary needed in Lambda). New commits travel in their own pack with no deltas, so each commit's id is recomputed from its real bytes, and the parents are read from inside it. Clients can now write **only** under `incoming/`. The graph, refs and published packs are written only by the Lambdas. |
| 3 | **Checking a push couldn't scale with its size.** Verifying the uploaded pack in one Lambda would hit the time, memory and payload limits on big pushes. | Real verification means reading the whole pack. A 5 GB push doesn't fit in one 15-minute Lambda, and objects can be bigger than Lambda's memory. | **Split the pack into pieces and verify them in parallel** (`s3l/pipeline.py`, `template.yaml`). The client cuts each pack into ~64 MiB pieces on object boundaries (`git index-pack` gives the offsets). A Step Functions **Distributed Map** runs one Lambda per piece, up to 100 at once. Each one streams only its byte range and inflates objects 1 MiB at a time, so memory doesn't grow with object size. Results go to S3, not through Step Functions, so its 256 KB payload limit doesn't cap a push. A client that lies about piece boundaries fails verification. |
| 4 | **Uploads were one `PutObject` with the whole pack in memory.** | 5 GB maximum per upload, and RAM equal to the pack size. Fetch also loaded each pack into memory. | **Streamed multipart uploads** (`s3l/storage.py`). `git pack-objects` writes to a temp file, which goes up in 16 MiB parts (raising the limit to 5 TB). Fetch streams each pack to a temp file. The server copies verified packs with server-side `CopyObject`, or multipart copy above 1 GiB, guarded by the ETag it verified. |
| 5 | **Fetch got slower with every push.** Every push added a pack, and nothing merged them. | Clone time and request count grew with the number of pushes ever made. | **Compaction Lambda** (`pipeline.compact`). When a push leaves ≥ 8 small packs, the state machine starts compaction in the background. It joins them into one pack; that's valid because pack delta offsets are relative. `packs.json` records which old packs each merged pack `contains`, so clients that already have them skip it. Old packs are deleted only after a 1-hour grace period, so in-flight downloads finish. |
| 6 | **Multi-branch pushes could half-succeed.** Each branch was its own S3 object with its own conditional write. | `git push origin main topic` could move `topic` and fail on `main`. | **All refs in one `refs.json`, updated with one compare-and-swap** (`s3l/repo.py`). A push moves all its branches or none. When the CAS loses because someone pushed *another* branch, the server re-reads, re-checks and retries, so unrelated pushes don't fail each other. |
| 7 | **Packs from rejected pushes stayed forever.** | Wasted storage. | Uploads land in `incoming/`, which a **bucket lifecycle rule** expires after 2 days, along with stuck multipart uploads. A cheap "is the client's view stale?" check runs before anything is copied, so the most common rejection (someone pushed first) leaves nothing behind. |
| 8 | **An out-of-date push uploaded everything, then got refused.** | Bob's push re-sent all 31 commits, only for the server to say "fetch first". | The client now refuses a push that's behind **before uploading anything**, and counts commits it already fetched from the remote as ones the server has, so a retry after `pull --rebase` sends only the new commit. The server still checks everything. |
| — | **Lambda's 6 MB invoke payload** | (Never actually hit.) | Pack data has always gone straight to S3. Lambdas and Step Functions only pass small JSON (ids, keys, counts). |

## Architecture

![Architecture: the laptop uploads to incoming/ and starts the Step Functions pipeline; Lambdas verify and publish into the repo; clones read S3 directly](docs/architecture.svg)

### One push, checked in pieces

![Each pack is cut between objects, and every piece is checked by its own Lambda in parallel, then one Commit step moves the branches](docs/pieces.svg)

### Two pushes at once

![Two pushes race; S3's conditional write lets one win and the other is refused after re-checking](docs/race.svg)

The diagrams follow your system's light or dark mode.

**Push** (all refs in one push):
1. The client writes two packs to temp files:
   - `commits.pack`: the new commits, with **no deltas**, so the server can hash each one;
   - `data.pack`: trees and blobs, fully delta-compressed.
2. `git index-pack` gives every object's offset. The client cuts each pack into
   ~64 MiB pieces on object boundaries, streams both packs up with multipart
   uploads, then writes `manifest.json` (the packs, their pieces and the ref updates).
3. It starts the state machine and waits:
   - **Plan** checks the manifest, reads each pack's header (object count) and
     trailer (pack id), checks the pieces cover each pack exactly, and writes
     `tasks.json`.
   - **VerifyPieces** (Distributed Map, one Lambda per piece) streams one byte
     range. It checks the piece starts and ends on object boundaries and that
     every object inflates to its stated size. It allows only whole commits in
     `commits.pack` and no commits or tags in `data.pack`, and it hashes each
     commit and reads its parents. Findings go to `work/`.
   - **Commit**:
     - rejects early if any ref is stale;
     - adds up the pieces and checks the object counts match the pack headers;
     - copies the packs into `<repo>/packs/`, guarded by the verified ETag, and lists them in `packs.json`;
     - adds the verified commits to the graph (every parent must already exist);
     - finally moves all refs in one conditional write on `refs.json`.
   - **Compact** runs in the background if there are many small packs.

**Fetch / clone:** one GET of `refs.json`, one of `packs.json`, then stream any
packs not seen before into `git index-pack`. No Lambda involved.

**Who can write what (IAM):** clients may read the bucket, upload under
`incoming/` and start or describe the state machine. Everything else is written
only by the Lambdas. See `GitClientPolicy` in `template.yaml`.

## Layout

| Path | What |
|---|---|
| `s3l/storage.py` | Storage interface: conditional writes, ranged streaming reads, multipart upload, guarded copy. `S3Storage` and `LocalStorage` (a folder that mimics S3) |
| `s3l/pack.py` | Streaming pack reader: checks a piece, hashes commits, joins packs. No git needed |
| `s3l/graph.py` | Sharded commit graph with generation numbers |
| `s3l/repo.py` | Bucket layout, `refs.json` all-or-nothing updates, `packs.json` |
| `s3l/pipeline.py` | Server steps: `plan`, `verify_piece`, `commit`, `compact`, plus `run_push_locally` |
| `s3l/helper.py` | `git-remote-s3l`, the Git remote helper (`capabilities`, `list`, `fetch`, `push`) |
| `s3l/updater.py` | Runs a push: Step Functions (`sfn:<arn>`) or in-process (`local`) |
| `lambda/handler.py` | Lambda entry points for the four steps |
| `template.yaml` | AWS SAM template: bucket (with lifecycle rules), 4 Lambdas, state machine, client IAM policy |
| `scripts/package_lambda.sh` | Builds `build/lambda/` (handler + `s3l`) for SAM |
| `tests/` | pytest suite |

## Run it locally (no AWS)

```sh
python3 -m venv .venv
.venv/bin/pip install -e '.[test]'
.venv/bin/python -m pytest -q
```

Try it by hand. `S3L_LOCAL_ROOT` makes each "bucket" a folder, and the push
pipeline runs in-process instead of in Step Functions:

```sh
export PATH="$PWD/.venv/bin:$PATH" S3L_LOCAL_ROOT=/tmp/s3l-buckets
mkdir /tmp/demo && cd /tmp/demo && git init -b main && git commit --allow-empty -m first
git push s3l://my-bucket/demo main
git clone s3l://my-bucket/demo /tmp/demo-clone
```

Settings (environment variables):

| Variable | Default | What |
|---|---|---|
| `S3L_PUSH_RUNNER` | `local` if `S3L_LOCAL_ROOT` is set | `sfn:<state machine ARN>` for AWS |
| `S3L_PIECE_SIZE` | 64 MiB | Target piece size for parallel verification |
| `S3L_PART_SIZE` | 16 MiB | Multipart upload part size (S3 minimum 5 MiB) |
| `S3L_COMPACT_MIN_PACKS` | 8 | Compact when at least this many small packs exist |
| `S3L_COMPACT_SMALL` | 32 MiB | Packs under this size count as small |
| `S3L_RETIRE_GRACE` | 3600 s | How long merged-away packs stay before deletion |

## Tests (60, all passing)

- `test_refs.py`:
  - ref rules: stale, fast-forward, force, unknown commit;
  - **all-or-nothing multi-branch pushes**;
  - a **compare-and-swap race** on one branch, 20 runs, exactly one winner each time;
  - two pushes to *different* branches at once, 10 runs, both always succeed.
- `test_graph.py`:
  - generation numbers;
  - **20,000 commits apart in ≤ 256 reads**;
  - the walk stops early on unrelated history;
  - missing parents are rejected;
  - concurrent writers merging into the same shards.
- `test_pack.py`: the pure-Python reader against packs made by real git:
  - commit ids and parents match git's;
  - delta-compressed data read piece by piece;
  - off-boundary pieces are rejected;
  - joined packs pass `git index-pack`.
- `test_pipeline.py`: the whole server pipeline, including **a cheating client**:
  - forged commits;
  - a data pack passed off as the commits pack;
  - lying piece boundaries;
  - an upload swapped after verification;
  - missing parents;
  - compaction and its grace-period deletion.
- `test_s3_backend.py`: on moto (fake S3):
  - conditional writes and a race;
  - a **3-part multipart upload**, ranged reads and a guarded copy;
  - the pipeline through the real Lambda handlers.
- `test_e2e.py`: **real `git`** with 300-byte pieces, so every push is split many ways:
  - push, clone, fetch, branches;
  - an out-of-date push refused before uploading anything, then fixed with
    `pull --rebase` (and the retry sends only the one new commit);
  - an all-or-nothing multi-branch push;
  - clone and pull after compaction, then `git fsck --strict`.

## How it would deploy (not done here)

Needs the AWS SAM CLI and credentials. Nothing in this repo touches AWS.

```sh
./scripts/package_lambda.sh
sam deploy --guided --parameter-overrides BucketName=<unique-bucket-name>
```

Then:
- attach the `ClientPolicyArn` output to each pusher's IAM user or role;
- put `git-remote-s3l` on their `PATH` (`pip install .`);
- set `S3L_PUSH_RUNNER=sfn:<PushStateMachineArn output>`;
- use `s3l://<bucket>/<repo>` URLs.

## Known limits (still)

- **Still untested on real AWS.** The state machine, Distributed Map, IAM policy
  and lifecycle rules have only been checked for structure. Each step's code is
  tested through the real handlers on moto.
- **Push latency:** a Standard Step Functions execution adds about a second or two
  per push, even for tiny ones. A fast path for small pushes (one Lambda doing
  all steps) would fix it.
- **Trees and blobs aren't fully checked on the server.** Each piece checks
  objects are well-formed, but resolving deltas *across* pieces would need the
  whole pack. Git checks everything on fetch (`index-pack`), so corrupt data from
  a pusher shows up there, not silently. Commits *are* fully verified, so the
  graph and fast-forward checks can't be fooled.
- **A single huge object** (say a 3 GB file) is one piece, because pieces can't
  split an object. It streams fine but must finish within the 5-minute Express
  child limit. Git LFS-style content chunking for big files is the next step.
- **Compaction is capped** at 2 GiB per run (built on Lambda's `/tmp`), and it
  only merges small packs. Big packs stay separate. That's fine for fetch.
- **Fetch downloads every pack it hasn't seen,** not just what the requested
  refs need, and unreachable objects (from rejected or force-pushed history) are
  never garbage-collected.
- **No auth beyond IAM:** whoever has the client policy can push to every repo
  in the bucket. No per-repo permissions, protected branches or audit beyond
  CloudTrail and S3 versioning.
- **No ref deletion or annotated tags.**
- Graph shards grow with history. About 1M commits means roughly 120 MB across
  256 shards; a 3-hex-char shard split (4,096 shards) would be the next step.

## Next steps

1. Deploy for real and run the race and large-push tests against actual S3 and Step Functions.
2. A fast path for small pushes, skipping Step Functions.
3. Per-repo permissions (IAM conditions on key prefix, or a policy check in Plan), protected branches, ref deletion, tags.
4. Content-chunked large files (LFS-style), so a huge file can be split and checked in pieces too.
5. Smarter fetch: download only packs reachable from the requested refs; garbage-collect unreachable objects.

## License

MIT, see `LICENSE`.
