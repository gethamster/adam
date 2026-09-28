#!/usr/bin/env bash
# Turn a finished horde task in the adam project into a GitHub PR.
# Usage: horde-result-pr.sh TASK_ID BRANCH "PR title"
set -euo pipefail
task=$1; branch=$2; title=$3
repo=${ADAM_HORDE_REPO:-$HOME/code/adam-horde}
export PATH=/opt/homebrew/bin:$HOME/.cargo/bin:$HOME/.local/bin:$PATH
cd "$repo"
git checkout -q main && git pull -q --ff-only
ws=$(horde --project adam result "$task" | python3 -c 'import json,sys;print(json.load(sys.stdin)["result_workspace"])')
git fetch -q "$ws" HEAD:"refs/horde/$task"
# The snapshot is one commit with the whole tree: find the main commit it started from.
best=""; bestn=999999
for c in $(git rev-list --max-count=60 origin/main); do
  n=$(git diff --name-only "$c" "refs/horde/$task" | wc -l)
  if [ "$n" -lt "$bestn" ]; then bestn=$n; best=$c; fi
done
echo "base $(git log --oneline -1 "$best") ($bestn files changed)"
git checkout -q -B "$branch" "$best"
git diff --name-only --diff-filter=d "$best" "refs/horde/$task" | xargs git checkout "refs/horde/$task" --
git diff --name-only --diff-filter=D "$best" "refs/horde/$task" | xargs -r git rm -q --
git commit -q -m "$title

Produced by horde task $task (plan/implement/review on the fleet).

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
if ! git merge -q --no-edit origin/main; then
  conflicted=$(git diff --name-only --diff-filter=U)
  if [ "$conflicted" = "docs/TEST-PARITY.md" ]; then
    python3 "$(dirname "$0")/resolve-parity-conflict.py" docs/TEST-PARITY.md
    cargo xtask parity-summary --check
    git add docs/TEST-PARITY.md && git commit -q --no-edit
  else
    echo "MERGE CONFLICT on $branch:"; echo "$conflicted"; git merge --abort; git checkout -q main; exit 2
  fi
fi
git push -q -u origin "$branch"
gh pr create --base main --head "$branch" --title "$title" --body "Produced by horde task \`$task\` on the adam fleet (Claude plan/implement/review), merged with current main.

🤖 Generated with [Claude Code](https://claude.com/claude-code)"
git checkout -q main
