#!/bin/bash
# Remove cargo target/ dirs under horde workspaces with no writes in the last 120 minutes.
n=0
for base in /home/*/.local/share/horde; do
  while IFS= read -r t; do
    if [ -z "$(find "$t" -maxdepth 3 -mmin -120 -print -quit 2>/dev/null)" ]; then rm -rf "$t"; n=$((n+1)); fi
  done < <(find "$base" -maxdepth 8 -type d -name target -path '*/workspaces/*' -prune 2>/dev/null)
done
echo "pruned $n"; df -h / | tail -1
