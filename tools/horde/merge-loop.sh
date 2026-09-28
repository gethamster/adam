#!/usr/bin/env bash
# Merge the given adam PRs once every check passes. Treats GitHub's UNKNOWN
# mergeability as "try it"; a CONFLICTING PR gets main merged in (parity-doc
# conflicts auto-resolved). Usage: merge-loop.sh PR [PR...]
set -uo pipefail
export PATH=/opt/homebrew/bin:$HOME/.cargo/bin:$HOME/.local/bin:$PATH
L=${HORDE_LOOP_LOG:-$HOME/.config/horde/loop.log}
repo=${ADAM_HORDE_MERGE:-$HOME/code/adam-horde-merge}
prs="$*"
for round in $(seq 1 "${ROUNDS:-120}"); do
  next=""
  for p in $prs; do
    st=$(gh pr view "$p" --json state,mergeable -q '.state+" "+.mergeable' 2>/dev/null)
    case "$st" in MERGED*|CLOSED*) continue;; esac
    if [ "${st#* }" = CONFLICTING ]; then
      b=$(gh pr view "$p" --json headRefName -q .headRefName)
      ( cd "$repo" && git fetch -q origin && git checkout -q -f -B "$b" "origin/$b" &&
        if git merge -q --no-edit origin/main; then git push -q origin HEAD;
        elif [ "$(git diff --name-only --diff-filter=U)" = docs/TEST-PARITY.md ]; then
          python3 "$(dirname "$0")/resolve-parity-conflict.py" docs/TEST-PARITY.md >/dev/null &&
          git add docs/TEST-PARITY.md && git commit -q --no-edit && git push -q origin HEAD;
        else git merge --abort; echo "$(date +%H:%M) PR $p needs manual conflict resolution" >> "$L"; fi
        git checkout -q -f --detach ) 2>>"$L"
      echo "$(date +%H:%M) merged main into PR $p" >> "$L"
      next="$next $p"; continue
    fi
    checks=$(gh pr checks "$p" 2>&1 | awk -F'\t' '$1!~/smith/{print $2}')
    if echo "$checks" | grep -q fail; then echo "$(date +%H:%M) PR $p has failing checks" >> "$L"; continue; fi
    if [ -n "$checks" ] && ! echo "$checks" | grep -qv pass; then
      if gh pr merge "$p" --squash --delete-branch --subject "$(gh pr view "$p" --json title -q .title) (#$p)" >/dev/null 2>&1; then
        echo "$(date +%H:%M) merged PR $p" >> "$L"; continue
      fi
    fi
    next="$next $p"
  done
  prs=$next
  [ -z "$(echo "$prs" | tr -d ' ')" ] && break
  [ "${ROUNDS:-120}" = 1 ] || sleep 120
done
echo "$(date +%H:%M) merge-loop done; left:$prs" >> "$L"
