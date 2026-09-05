---
"@cloudflare/computer": patch
---

Say which setup step is missing when the worker shell cannot reach its Durable Object. A compatibility date before `2025-11-17` leaves `ctx.exports` undefined, and a missing `WorkspaceServiceProxy` re-export leaves it incomplete; both used to surface as the same `TypeError` naming a symbol the caller never wrote. `WorkerShellBackend` now checks each and reports the one that applies.
