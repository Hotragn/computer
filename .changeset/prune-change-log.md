---
"@cloudflare/dofs": minor
"@cloudflare/computer-rpc": minor
"@cloudflare/computer": minor
---

Bound the change log against delete activity. `vfs_changes` gained a row for every removed path and never lost one, so a workspace that repeatedly built and cleaned a tree grew its store for the lifetime of the Durable Object. `Workspace.compactChanges()` now reclaims the tombstones every syncing backend has already acknowledged, and a peer resuming from a cursor below the reclaimed range is told with `ECHANGES_TRUNCATED` and re-baselines instead of silently keeping files the store considers deleted.
