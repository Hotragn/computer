---
"@cloudflare/dofs": minor
"@cloudflare/computer": minor
---

Make orphan reclamation reachable. `gc` swept unreferenced blob and manifest rows but was never exported and never called, so the bytes behind every overwrite, `rm`, and interrupted streaming write stayed in the store for its lifetime. It is now exported from `@cloudflare/dofs` and available to hosts as `Workspace.gc()`, which reports how many blobs and manifests it freed.
