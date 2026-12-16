# Records docs/demo.gif. Run from the repo root:
#   DEMO=/tmp/s3l-demo docs/demo/setup.sh && DEMO=/tmp/s3l-demo vhs docs/demo/demo.tape
Output docs/demo.gif

Set Shell "bash"
Set FontSize 17
Set Width 1300
Set Height 780
Set Padding 26
Set Theme "Catppuccin Mocha"
Set TypingSpeed 28ms
Set WindowBar Colorful
Set WindowBarSize 36

Hide
Type 'bash --noprofile --norc' Enter
Type 'source "$DEMO/env.sh" && cd "$DEMO/alice" && clear' Enter
Sleep 500ms
Show

Type "# Git hosting with no servers: S3 for storage, Lambda for writes." Enter
Sleep 600ms
Type "# Alice pushes a 30-commit repo. The pack is cut into pieces," Enter
Type "# and each piece is verified by its own Lambda, in parallel." Enter
Sleep 400ms
Type "git push origin main" Sleep 300ms Enter
Sleep 3500ms

Type "# Bob clones straight from S3. No Lambda involved in reads." Enter
Type "git clone -q s3l://demo-bucket/acme/app ../bob && cd ../bob && git log --oneline -2" Sleep 300ms Enter
Sleep 3000ms

Type "clear" Enter
Type "# Both commit on top of the same base..." Enter
Type 'echo "# search" >> app.py && git commit -qam "Add search"' Enter
Sleep 600ms
Type "# ...but Alice pushes first." Enter
Type "cd ../alice" Enter
Type 'echo "# fix" >> api.py && git commit -qam "Fix login bug" && git push -q origin main' Sleep 300ms Enter
Sleep 2500ms
Type "cd ../bob" Enter
Type "git push origin main" Sleep 300ms Enter
Sleep 3500ms

Type "# Refused before uploading a byte. Even if two pushes race, the" Enter
Type "# S3 conditional write lets only one win. Bob rebases, retries:" Enter
Type "git pull -q --rebase origin main && git push origin main" Sleep 300ms Enter
Sleep 3500ms
Type "git log --oneline -3" Enter
Sleep 4500ms
