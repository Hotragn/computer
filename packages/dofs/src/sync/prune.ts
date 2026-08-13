import { createWorkspaceError } from "../errors.js";
import type { Database } from "../storage.js";
import { type ChangeCursor, currentRev, readPushCursor } from "./watermarks.js";

// vfs_changes is append-only everywhere else in the package. fs/rm
// stamps one tombstone per removed path and fs/rename stamps one per
// path in a moved subtree, so a single recursive delete costs
// O(subtree) rows and an agent loop that repeatedly builds and cleans
// a tree adds rows without ever giving any back. In a Durable Object
// the SQLite store is the durable substrate, so that growth has no
// natural ceiling and no operator remedy short of recreating the
// workspace. This module gives the rows back.
//
// Pruning is caller-driven. The floor depends on which backends can
// still consume the log, and only the host that registered them knows
// that set — the table cannot supply it, because initializeSchema
// seeds a pushRev row for the 'default' backend on every database.
// A workspace that only ever runs a named backend therefore carries a
// permanent 0 under 'default', and a floor taken over whatever rows
// happen to exist would sit at 0 forever and prune nothing.

// Scope under which the prune high-water mark is stored in
// _vfs_watermark. The mark describes the store as a whole rather than
// one backend's progress through it, so it does not belong under a
// backend id. The `k` column already separates it from the
// per-backend 'pushRev' and 'fetchRev' rows; the scope only keeps it
// from colliding with a backend that happens to be called 'default'.
const PRUNE_SCOPE = "*";
const PRUNED_REV_KEY = "prunedRev";

export interface PruneChangesOptions {
  // Every backend that can still be told about a tombstone in this
  // store. A backend with no pushRev row reads as 0 and drops the
  // floor to 0, which stops the prune outright, so passing an
  // incomplete list can only prune less than it should, never more.
  //
  // An empty list is not an oversight to guard against, it is a
  // caller stating that nothing consumes this log — a workspace built
  // with no backend at all, which the package supports and which
  // otherwise accumulates tombstones no one will ever read. The
  // minimum over no consumers is unbounded, so the whole log goes.
  backends: readonly string[];
}

export interface PruneChangesResult {
  // The rev the log is now pruned through. Monotonic: it never moves
  // backwards, even when a backend's pushRev is reset to 0.
  prunedRev: number;
  // Rows removed by this call.
  rowsFreed: number;
}

// The highest rev whose tombstones every listed backend has already
// been offered, and which is therefore safe to drop.
//
// Only pushRev participates. The obvious instinct is to fold fetchRev
// in as well for safety, but a fetch cursor is a position in the
// *peer's* rev space, not ours: pullOnce advances it from entries the
// remote stamped, and the server's push handler advances it to the
// incoming senderRev. Folding a foreign rev space into a minimum over
// our own produces a number that means nothing. It would also defeat
// the prune in the one topology that needs it, because a container's
// rev space restarts at 0 on every boot and would pin the floor there.
export function prunableRev(db: Database, backends: readonly string[]): number {
  // No consumers means nothing is owed, so the whole log is prunable.
  // currentRev is the highest rev any tombstone can carry.
  if (backends.length === 0) return currentRev(db);
  let floor = Number.POSITIVE_INFINITY;
  for (const backend of backends) {
    const cursor = readPushCursor(db, backend);
    // A push that stopped inside a rev has shipped only the paths up
    // to cursor.path; the rest of that rev is still owed, so the rev
    // itself is not prunable yet. Only a fully drained rev, which the
    // cursor marks with a null path, counts at its own value. This is
    // the same convention coalesceChanges applies to its lower bound.
    const drained = cursor.path === null ? cursor.rev : cursor.rev - 1;
    if (drained < floor) floor = drained;
    // Nothing below 0, so stop as soon as a backend pins the floor
    // there rather than reading the rest.
    if (floor <= 0) return 0;
  }
  return floor;
}

// The rev this store's change log has been pruned through. Zero on a
// store that has never been pruned.
export function prunedRev(db: Database): number {
  return (
    db.scalar<number>(
      "SELECT v FROM _vfs_watermark WHERE k = ? AND backend = ?",
      PRUNED_REV_KEY,
      PRUNE_SCOPE,
    ) ?? 0
  );
}

// Drop every tombstone at or below the floor the listed backends
// permit, and record how far the log has been pruned.
//
// The delete and the high-water mark move in one transactionSync so a
// failure between them cannot leave rows gone with the mark still
// claiming they are present — the direction that would let a
// truncated fetch pass the check below unnoticed. Pruning does not
// share a transaction with the writeWatermark call that made it
// possible: it is idempotent and monotonic, so a crash in between
// costs a later prune, not correctness.
export function pruneChanges(db: Database, options: PruneChangesOptions): PruneChangesResult {
  const floor = prunableRev(db, options.backends);
  return db.transactionSync(() => {
    const previous = prunedRev(db);
    // Revs are monotonic, so no tombstone can appear at or below a
    // floor we have already swept. A floor that has not advanced has
    // nothing left to remove.
    if (floor <= previous) return { prunedRev: previous, rowsFreed: 0 };

    db.run("DELETE FROM vfs_changes WHERE rev <= ?", floor);
    const rowsFreed = db.scalar<number>("SELECT changes()") ?? 0;
    db.run(
      "INSERT INTO _vfs_watermark (k, backend, v) VALUES (?, ?, ?) " +
        "ON CONFLICT(k, backend) DO UPDATE SET v = excluded.v",
      PRUNED_REV_KEY,
      PRUNE_SCOPE,
      floor,
    );
    return { prunedRev: floor, rowsFreed };
  });
}

// Refuse to serve a change stream we can no longer make complete.
//
// A cursor arriving over the wire belongs to the peer, and a peer that
// resumes from below the prune floor would be handed live state with
// the matching tombstones already gone: it would keep files this store
// considers deleted and nothing would report it. Silent divergence is
// a worse failure than an unbounded table, so this fails loudly
// instead and lets the caller re-baseline. ELOG_TRUNCATED on the exec
// log is the same trade made in the same place.
//
// A rev-0 cursor is exempt. It does not mean "resume from the
// beginning of the log", it means "send me a full baseline", which is
// the recovery this error is asking for in the first place.
export function assertChangesNotTruncated(db: Database, after: ChangeCursor | number): void {
  const rev = typeof after === "number" ? after : after.rev;
  if (rev === 0) return;
  const floor = prunedRev(db);
  if (rev >= floor) return;
  throw createWorkspaceError(
    "ECHANGES_TRUNCATED",
    `Change log is pruned through rev ${floor}; cursor at rev ${rev} can no longer be served. ` +
      "Re-baseline from rev 0.",
  );
}
