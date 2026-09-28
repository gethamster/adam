#!/usr/bin/env bash
# Install a GitHub token for the horde user on every fleet worker, via `gh auth login --with-token`
# plus `gh auth setup-git`, so git clone/fetch/push and gh work there. The token is read from a
# hidden prompt and piped over SSH stdin; it is never echoed, put on a command line, or written
# to disk on this Mac.
#
# Create the token first: https://github.com/settings/personal-access-tokens/new
#   Resource owner: gethamster; Repository access: only gethamster/adam (add others if wanted)
#   Permissions: Contents = Read and write, Pull requests = Read and write, Metadata = Read
set -euo pipefail
export PATH=/opt/homebrew/bin:$HOME/.local/google-cloud-sdk/bin:$PATH
A=(--account "${GCLOUD_ACCOUNT:?set GCLOUD_ACCOUNT}" --project "${GCLOUD_PROJECT:-horde-fleet}")
# Override with HORDE_WORKERS="name:zone:user name:zone:user".
read -r -a WORKERS <<< "${HORDE_WORKERS:-horde-ax-1:us-central1-a:andrew_tryhamster_com horde-w2:us-central1-c:horde horde-w3:us-central1-b:horde}"

read -rsp "GitHub token for the fleet (input hidden): " GH_TOKEN; echo
[ -n "$GH_TOKEN" ] || { echo "No token entered; nothing changed."; exit 1; }

for w in "${WORKERS[@]}"; do
  IFS=: read -r name zone user <<< "$w"
  printf '%s\n' "$GH_TOKEN" | gcloud compute ssh "$name" "${A[@]}" --zone "$zone" --quiet \
    --command "cat | sudo -u $user -H bash -c 'gh auth login --hostname github.com --with-token && gh auth setup-git && gh api repos/gethamster/adam -q .full_name'" \
    2>/tmp/gh-token-err.$$ | sed "s/^/$name: can read /" || { echo "$name: FAILED"; grep -vE "NumPy|IAP|iap/docs|WARNING|External IP|^$" /tmp/gh-token-err.$$ | tail -3; }
done
unset GH_TOKEN
rm -f /tmp/gh-token-err.$$
echo "Done. To revoke later: delete the token on GitHub; workers lose access immediately."
