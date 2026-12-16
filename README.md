# serverless-git

A proof of concept: **Git hosting with no servers.** Repo data lives in S3. Reads
go straight to S3. Ref updates (the only part that needs coordination) go through
one AWS Lambda that uses **S3 conditional writes** as compare-and-swap, so two
pushes at the same moment can't overwrite each other, and no database or lock
service is needed.

```sh
git clone s3l://my-bucket/team/project
git push origin main
```

This is a skeleton, not a product. It works end to end against a local
filesystem backend and a fake S3 (moto). It has **not** been deployed to AWS.

## Architecture

```
 developer laptop                                AWS
 ┌──────────────────────┐
 │ git                  │   list / fetch    ┌──────────────────────────────┐
 │  └─ git-remote-s3l ──┼──── GET/LIST ────▶│ S3 bucket                    │
 │     (remote helper)  │                   │  <repo>/HEAD                 │
 │                      │   push: upload    │  <repo>/refs/heads/<branch>  │◀─┐
 │                      ├──── PUT ─────────▶│  <repo>/packs/<sha1>.pack    │  │ conditional PUT
 │                      │  packs + commits  │  <repo>/commits/<sha>        │  │ If-Match: <etag>
 │                      │                   └──────────────────────────────┘  │ If-None-Match: *
 │                      │   push: move ref  ┌──────────────────────────────┐  │
 │                      ├──── Invoke ──────▶│ Lambda: s3l-ref-updater      ├──┘
 └──────────────────────┘ {ref, old, new}   │  stale? fast-forward? CAS    │
                                            └──────────────────────────────┘
```

**Push**, per ref:
1. The helper runs `git pack-objects` for commits the remote doesn't have and
   uploads the pack to `packs/`, then writes one `commits/<sha>` entry per new
   commit (its parent list). Packs go straight to S3, so they never pass through
   Lambda's payload limit.
2. It invokes the Lambda with `{ref, old, new}`. The Lambda:
   - reads the ref and its ETag, rejects if it isn't at `old` (**stale**);
   - rejects if `new` was never uploaded;
   - walks `commits/` from `new` looking for `old`, rejects if not found
     (**non-fast-forward**; `git push --force` skips this check);
   - writes the ref with `If-Match: <etag>` (or `If-None-Match: *` to create it).
     If someone else moved the ref in between, S3 answers 412 and the push is
     rejected (**lost race**). Exactly one concurrent writer wins.

**Fetch / clone:** the helper lists refs, downloads any packs it hasn't seen
before, and runs `git index-pack` on them. No Lambda involved.

**Who can write what (IAM):** clients may read the bucket and upload to
`*/packs/*` and `*/commits/*` only. Only the Lambda may write `refs/` and `HEAD`.
See `GitClientPolicy` in `template.yaml`.

## Layout

| Path | What |
|---|---|
| `s3l/storage.py` | Storage interface; `S3Storage` (native conditional writes) and `LocalStorage` (a folder that mimics them, for offline use) |
| `s3l/repo.py` | Bucket layout and the ref-update rules (stale, fast-forward, CAS) |
| `s3l/helper.py` | `git-remote-s3l`, the Git remote helper (`capabilities`, `list`, `fetch`, `push`) |
| `s3l/updater.py` | Client side of "move this ref": invoke Lambda, or run in-process locally |
| `lambda/handler.py` | Lambda entry point; the only writer of refs |
| `template.yaml` | AWS SAM template: bucket, Lambda, client IAM policy |
| `scripts/package_lambda.sh` | Builds `build/lambda/` (handler + `s3l`) for SAM |
| `tests/` | pytest suite |

## Run it locally (no AWS)

```sh
python3 -m venv .venv
.venv/bin/pip install -e '.[test]'
.venv/bin/python -m pytest -q
```

Try it by hand. `S3L_LOCAL_ROOT` makes each "bucket" a folder, and the ref
updater runs in-process instead of in Lambda:

```sh
export PATH="$PWD/.venv/bin:$PATH" S3L_LOCAL_ROOT=/tmp/s3l-buckets
mkdir /tmp/demo && cd /tmp/demo && git init -b main && git commit --allow-empty -m first
git push s3l://my-bucket/demo main
git clone s3l://my-bucket/demo /tmp/demo-clone
```

## Tests

- `tests/test_refs.py`: ref rules on the local backend, including a
  **compare-and-swap race** (two threads move the same ref from the same base,
  run 20 times; exactly one wins every time and the loser gets a stale/lost-race error).
- `tests/test_s3_backend.py`: the same conditional writes against moto (fake S3),
  an S3 race, and the Lambda handler.
- `tests/test_e2e.py`: **real `git`** pushing to `s3l://`, cloning back,
  incremental push and pull, a second branch, and a rejected non-fast-forward
  push that succeeds after `pull --rebase`.

## How it would deploy (not done here)

Needs the AWS SAM CLI and credentials; nothing in this repo touches AWS.

```sh
./scripts/package_lambda.sh
sam deploy --guided --parameter-overrides BucketName=<unique-bucket-name>
```

Then attach the `ClientPolicyArn` output to each pusher's IAM user/role, put
`git-remote-s3l` on their `PATH` (`pip install .`), and use
`s3l://<bucket>/<repo>` URLs. The client invokes the function named by
`S3L_REF_UPDATER` (default `lambda:s3l-ref-updater`).

## Known limits

- **Lambda limits:** the invoke payload is tiny (refs only), but the Lambda walks
  `commits/` one GET per commit to check fast-forward, and Lambda times out after
  at most 15 minutes. Very long histories between `old` and `new` would be slow.
- **Large pushes:** each push uploads a single pack in one `PutObject` (5 GB max,
  and the whole pack is held in memory). No multipart upload, no resume.
- **Fetch downloads every pack it hasn't seen**, not just what's needed for the
  requested refs, and packs are never repacked/merged. Clone cost grows with the
  number of pushes.
- **The commit index is trusted.** The Lambda believes the `commits/` entries the
  client uploaded; a malicious client with write access could fake ancestry.
  Fine for "everyone with push access is trusted", not for anything more.
- **No auth beyond IAM.** Whoever has the client policy can push to every repo in
  the bucket. No per-repo permissions, no branch protection, no audit beyond
  CloudTrail/S3 versioning.
- **No ref deletion, no annotated tags** (only refs pointing at commits).
  Multi-ref pushes are not atomic: each ref is its own compare-and-swap.
- Orphaned packs from rejected pushes stay in the bucket (harmless, but cost money).
- No garbage collection, no LFS, no web UI, no pull requests.

## Next steps

1. Have the Lambda verify commits itself (parse commit objects out of the
   uploaded pack) so the commit index can't be forged.
2. Smarter fetch: a pack manifest per ref so clones only download what they need,
   plus a periodic "repack" Lambda that merges small packs.
3. Multipart uploads for big pushes; presigned URLs so clients need no direct S3
   write permission.
4. Per-repo permissions (IAM conditions on key prefix, or a small policy check in
   the Lambda), protected branches, ref deletion.
5. Deploy for real and run the race test against actual S3.

## License

MIT, see `LICENSE`.
