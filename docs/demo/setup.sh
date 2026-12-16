#!/usr/bin/env bash
# Builds the starting point for demo.tape: a 30-commit repo for "alice" and an
# empty local "bucket". Everything lives under $DEMO; nothing touches AWS.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DEMO="${DEMO:?set DEMO to a scratch folder}"
rm -rf "$DEMO" && mkdir -p "$DEMO"
cat > "$DEMO/env.sh" <<ENV
export PATH="$ROOT/.venv/bin:\$PATH"
export S3L_LOCAL_ROOT="$DEMO/buckets"   # each "bucket" is a folder; same rules as S3
export S3L_PIECE_SIZE=2500              # small pieces so the demo shows the split
export GIT_CONFIG_GLOBAL="$DEMO/gitconfig" GIT_CONFIG_NOSYSTEM=1
export BASH_SILENCE_DEPRECATION_WARNING=1
export PS1='\[\e[1;36m\]\W\[\e[0m\] \[\e[90m\]\$\[\e[0m\] '
ENV
printf '[user]\n\tname = Demo\n\temail = demo@example.com\n[init]\n\tdefaultBranch = main\n[advice]\n\tskippedCherryPicks = false\n' > "$DEMO/gitconfig"
source "$DEMO/env.sh"
mkdir "$DEMO/alice" && cd "$DEMO/alice" && git init -q
python3 - <<'PY'
import random, subprocess
random.seed(7)
words = "user order cart item price total search login token session cache queue retry index".split()
for i in range(30):
    name = ["app.py", "api.py", "models.py", "README.md", "store.py"][i % 5]
    with open(name, "a") as f:
        for _ in range(40):
            f.write("def %s_%d(): return %r\n" % (random.choice(words), random.randint(0, 9999),
                    " ".join(random.choice(words) for _ in range(8))))
    subprocess.run(["git", "add", "-A"], check=True)
    subprocess.run(["git", "commit", "-qm", "Commit %d: work on %s" % (i + 1, name)], check=True)
PY
git remote add origin s3l://demo-bucket/acme/app
