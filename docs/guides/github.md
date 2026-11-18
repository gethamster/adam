---
title: "GitHub tools"
description: "Configure the optional native Git integration and its credential boundaries."
---

The experimental `adam-git` extension contributes GitHub instructions, a pull-request skill, and tools resolved at `session.started`. Mounting `Config::default()` exposes no authenticated tools. Applications supply a linked typed `Config` with an App or user credential source and a mandatory per-command authorizer. The optional `adam` feature `git` reexports the crate as `adam::git`; applications can also depend directly on `adam-git`.

Authenticated command execution currently fails closed because provider-owned credential execution isolation is not yet available. Conditional header transforms, a non-root user, and an ephemeral proxy overlay alone do not isolate a live placeholder from other sandbox processes. The shipped default Docker image is not a supported authenticated Git environment. Installing `gh` and setting `USER` alone does not enable this path.

## Configuration and authorization

Mount the extension from `agent/extensions/git.rs` with `adam::mount!(adam_git, config)`. Use `GitHubAppConfig::new(app_id, private_key, authorize)` or `GitHubUserConfig::new(authorization, authorize)` inside `GitHubConfig`, then `Config::new(github)`. The App private key and authorization functions remain in the linked typed value. Serialized mount metadata cannot reconstruct authenticated authority.

The authorizer receives the final parsed argument vector, declared owner/repository, current caller, actual credential scope, and selected token. It must decide whether that caller may perform that command. Agent-wide approval policy still applies independently. A declared repository does not narrow a user's token: the callback sees `GitHubCredentialScope::User`. App credentials use the declared installation owner and optional repository, with the configured permission map sent in the token-mint body. App token caches partition by API base, App, installation, owner, repository, and permissions. Broad pre-resolved channel tokens are not accepted by this scoped mint path.

The guarded command path accepts literal `gh api` requests using simple argument quoting. Put the API path immediately after `gh api`; supported options are method, header, field, pagination, slurp, silent, and include. Host overrides, local file inputs, file-valued fields, and repository-discovery placeholders are rejected. General `gh`, `git`, and `gh-signed-commit` execution remain unavailable through the mounted tool. Trusted executables must resolve outside the model workspace, with root-owned, non-writable executable files and parent directories. A supported future provider must also attest a numeric non-root command identity, isolate credential execution, and protect its shared lease control files from model processes. Model-writable Git metadata and configuration require a separate execution boundary; a preflight inspection alone cannot prevent changes while a command starts.

## Credential lifetime and sign-in

The intended authenticated execution path passes opaque placeholders to sandbox commands. A proxy substitutes the real credential only when both the destination and original authorization header match the live lease. Real credentials belong to a runtime-only overlay, excluded from captured sandbox state. Cleanup revokes only the matching owner and lease and preserves successor leases and unrelated policy. Revocation leaves conservative proxy routing in place; ordinary policy and sandbox lifecycle operations own routing teardown.

Before a command starts, a user provider's required-authorization error retains the framework's typed sign-in pause. If a started command rejects its credential, the tool evicts that user's credential and settles the original call with an explicit warning that remote effects may already exist. The separate mounted `sign_in` tool obtains authorization without running a GitHub command. After signing in, inspect remote state before deciding whether to retry. Completing OAuth must not automatically rerun the original write. This integration does not implement approval-responder credential delegation.

Output and errors redact the real token, Basic authorization value, and placeholder forms. Combined stdout/stderr are bounded to 100,000 bytes. The per-session queue and sandbox lease lock wait up to 60 seconds; stale-lock recovery starts after 600 seconds, with a 60-second recovery guard. These mechanisms coordinate participating callers; they do not establish credential isolation from arbitrary sandbox processes.

## Signed commits

The native signed-commit helper is implemented and tested separately; the mounted command tool keeps this workflow disabled pending private Git metadata isolation. Its argument form is `gh-signed-commit --repo owner/name --branch branch -m headline`. Optional `--base` chooses the base for a missing branch, and `-b` supplies a body. The repository root and Git metadata must resolve inside the workspace. The helper rejects unstaged tracked changes, unmerged indexes, executable files, symlinks, submodules, and unsupported file modes. It reads exact index blobs rather than worktree content, sends `expectedHeadOid`, and fetches the declared HTTPS repository before advancing the local index to the accepted commit.

Individual blobs are limited to 25 MiB, aggregate blob data to 50 MiB, and index/API responses to 2 MiB. Inconclusive publication responses do not trigger a retry or reset the local repository. Check the remote branch before retrying. Authored attribution can append a validated co-author trailer to explicit pull-request bodies and signed-commit bodies; it preserves the original body file and leaves implicit editor/stdin bodies unchanged.
