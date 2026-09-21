#!/bin/sh
# Packaged skill resource smoke test.
#
# Port of eve's scripts/resource-token.js — a JS module exporting `RESOURCE_TOKEN` — to a plain,
# executable shell script: this repo carries zero TypeScript/JavaScript (a non-negotiable project
# constraint), and adam's packaged-skill "scripts/" convention is ordinary sandbox-executable
# scripts (see docs/sandbox.md's `scripts/run.sh` example), not a JS runtime. Prints the resource
# token on stdout.
set -eu

RESOURCE_TOKEN="toolkit-skill-script-ok-8M3P"
echo "$RESOURCE_TOKEN"
