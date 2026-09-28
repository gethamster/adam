#!/usr/bin/env bash
# Batch-harvest horde tasks: each succeeded task's changes are applied (3-way) onto a rolling
# batch branch; every BATCH tasks (or when nothing is pending) the branch is pushed as one PR.
# TEST-PARITY.md conflicts are auto-resolved; any other conflict skips that task (logged).
# Usage: det-harvest.sh IDS_FILE BRANCH_PREFIX [BATCH]
set -uo pipefail
export PATH=/opt/homebrew/bin:$HOME/.cargo/bin:$HOME/.local/bin:$PATH
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-${ADAM_HORDE_REPO:-$HOME/code/adam-horde}/target}
P=$(cd "$(dirname "$0")" && pwd); L=${HORDE_LOOP_LOG:-$HOME/.config/horde/loop.log}; repo=${ADAM_HORDE_BATCH:-$HOME/code/adam-horde-batch}
ids=$1; prefix=$2; BATCH=${3:-15}; done_f=$ids.done; prs_f=$ids.prs; touch "$done_f" "$prs_f"
cd "$repo" || exit 1
n=$(ls "$ids".batch-* 2>/dev/null | wc -l | tr -d ' '); batch=""; members=""; count=0

open_pr() {
  [ "$count" = 0 ] && return
  if cargo xtask parity-summary --check >/dev/null 2>&1 && cargo check -q --workspace --tests >/dev/null 2>&1; then :; else
    echo "$(date +%H:%M) det $batch fails local check; pushing anyway for CI" >> "$L"; fi
  git push -q -u origin "$batch" 2>>"$L"
  pr=$(gh pr create --base main --head "$batch" --title "Parity determinations: batch ${batch##*-} ($count horde tasks)" --body "Final determinations pass (every eve case ported or recorded eve-only with its title and reason). Horde tasks:$members

🤖 Generated with [Claude Code](https://claude.com/claude-code)" 2>>"$L" | grep -oE '[0-9]+$')
  echo "$(date +%H:%M) det $batch -> PR ${pr:-none} ($count tasks)" >> "$L"; [ -n "$pr" ] && echo "$pr" >> "$prs_f"
  echo "$members" > "$ids.batch-${batch##*-}"; batch=""; members=""; count=0; git checkout -q -f --detach origin/main
}

while :; do
  pending=0
  for id in $(grep -E '^[0-9a-f-]{36}$' "$ids" | sort -u); do
    grep -q "^$id" "$done_f" && continue
    st=$(horde --project adam summary "$id" 2>/dev/null | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])' 2>/dev/null)
    case "$st" in
      succeeded)
        if [ -z "$batch" ]; then n=$((n+1)); batch="$prefix-$n"; git fetch -q origin && git checkout -q -f -B "$batch" origin/main; fi
        ws=$(horde --project adam result "$id" | python3 -c 'import json,sys;print(json.load(sys.stdin)["result_workspace"])')
        git fetch -q "$ws" HEAD:"refs/horde/$id"
        best=""; bestn=999999
        for c in $(git rev-list --max-count=200 --branches --remotes); do
          k=$(git diff --name-only "$c" "refs/horde/$id" | wc -l); [ "$k" -lt "$bestn" ] && { bestn=$k; best=$c; }
        done
        if git diff --binary "$best" "refs/horde/$id" | git apply -3 --index 2>/dev/null; then ok=1
        elif [ "$(git diff --name-only --diff-filter=U)" = docs/TEST-PARITY.md ]; then
          python3 $P/resolve-parity-conflict.py docs/TEST-PARITY.md >/dev/null && git add docs/TEST-PARITY.md && ok=1
        else ok=0; fi
        if [ "$ok" = 1 ] && ! grep -qE '^(<<<<<<<|>>>>>>>)' docs/TEST-PARITY.md; then
          git commit -q -m "Parity determinations from horde ${id:0:8}

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" && members="$members ${id:0:8}" && count=$((count+1))
          echo "$id applied $batch" >> "$done_f"
        else
          git reset -q --hard HEAD; echo "$id conflict" >> "$done_f"
          echo "$(date +%H:%M) det ${id:0:8} conflict: $(git diff --name-only --diff-filter=U | tr '\n' ' ')" >> "$L"
        fi
        [ "$count" -ge "$BATCH" ] && open_pr ;;
      failed|cancelled|blocked) echo "$id $st" >> "$done_f"; echo "$(date +%H:%M) det ${id:0:8} $st" >> "$L" ;;
      *) pending=$((pending+1)) ;;
    esac
  done
  [ "$pending" = 0 ] && open_pr
  open=$(for p in $(sort -u "$prs_f"); do [ "$(gh pr view "$p" --json state -q .state 2>/dev/null)" = OPEN ] && echo "$p"; done | tr '\n' ' ')
  [ -z "$batch" ] && [ -n "${open// /}" ] && ROUNDS=1 $P/merge-loop.sh $open
  [ "$pending" = 0 ] && [ -z "$batch" ] && [ -z "${open// /}" ] && break
  sleep 600
done
echo "$(date +%H:%M) det-harvest done" >> "$L"
