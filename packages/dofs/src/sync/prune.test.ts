import { describe, expect, it } from "vitest";

import { mkdir } from "../fs/mkdir.js";
import { rm } from "../fs/rm.js";
import { withDB } from "../fs/with-db.js";
import { writeFile } from "../fs/writeFile.js";
import type { Database } from "../storage.js";
import { type ChangeEntry, materialiseChange } from "./changes.js";
import { coalesceChanges } from "./coalesce.js";
import { assertChangesNotTruncated, prunableRev, pruneChanges, prunedRev } from "./prune.js";
import { currentRev, writePushCursor } from "./watermarks.js";

function tombstoneCount(db: Database): number {
  return db.scalar<number>("SELECT COUNT(*) FROM vfs_changes") ?? 0;
}

// Create and remove `path`, leaving exactly one tombstone behind.
async function writeThenRemove(db: Database, path: string, at: number): Promise<void> {
  await writeFile(db, path, "x", {}, () => at);
  rm(db, path, {});
}

async function drain(entries: AsyncIterable<ChangeEntry>): Promise<ChangeEntry[]> {
  const out: ChangeEntry[] = [];
  for await (const entry of entries) out.push(entry);
  return out;
}

describe("prunableRev", () => {
  it("covers the whole log when nothing consumes it", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      // A workspace built with no backend still accumulates
      // tombstones, and no consumer will ever read them. The minimum
      // over an empty consumer set is unbounded, so the floor is the
      // highest rev any tombstone can carry.
      expect(prunableRev(db, [])).toBe(currentRev(db));
    });
  });

  it("is the lowest pushRev across the named backends", async () => {
    await withDB(async (db) => {
      writePushCursor(db, { rev: 40, path: null }, "container");
      writePushCursor(db, { rev: 12, path: null }, "worker");
      expect(prunableRev(db, ["container", "worker"])).toBe(12);
    });
  });

  it("is 0 when a named backend has never pushed", async () => {
    await withDB(async (db) => {
      writePushCursor(db, { rev: 40, path: null }, "container");
      // "worker" is registered but has no watermark row. It still
      // needs every tombstone, so it pins the floor at 0.
      expect(prunableRev(db, ["container", "worker"])).toBe(0);
    });
  });

  it("ignores the seeded default row when the caller does not name it", async () => {
    await withDB(async (db) => {
      // initializeSchema seeds pushRev 0 under 'default' on every
      // database. A floor taken over whatever rows exist would sit at
      // 0 forever in a workspace that only runs a named backend, and
      // the prune would silently never run.
      expect(prunableRev(db, ["container"])).toBe(0);
      writePushCursor(db, { rev: 40, path: null }, "container");
      expect(prunableRev(db, ["container"])).toBe(40);
    });
  });

  it("ignores fetchRev, which belongs to the peer's rev space", async () => {
    await withDB(async (db) => {
      writePushCursor(db, { rev: 40, path: null }, "container");
      // A container restarts its rev space at 0 on every boot. If the
      // floor folded fetchRev in, that would pin it at 0 and defeat
      // the prune in exactly the topology that needs it.
      db.run(
        "INSERT INTO _vfs_watermark (k, backend, v) VALUES (?, ?, ?) " +
          "ON CONFLICT(k, backend) DO UPDATE SET v = excluded.v",
        "fetchRev",
        "container",
        1,
      );
      expect(prunableRev(db, ["container"])).toBe(40);
    });
  });
});

describe("pruneChanges", () => {
  it("drops tombstones at or below the floor and keeps the rest", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/early.txt", 1);
      const acknowledged = currentRev(db);
      await writeThenRemove(db, "/late.txt", 2);
      expect(tombstoneCount(db)).toBe(2);

      writePushCursor(db, { rev: acknowledged, path: null }, "container");
      const result = pruneChanges(db, { backends: ["container"] });

      expect(result).toEqual({ prunedRev: acknowledged, rowsFreed: 1 });
      expect(tombstoneCount(db)).toBe(1);
      const remaining = db.one<{ path: string }>("SELECT path FROM vfs_changes");
      expect(remaining?.path).toBe("/late.txt");
    });
  });

  it("prunes nothing while a second backend is behind", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      const acknowledged = currentRev(db);
      expect(tombstoneCount(db)).toBe(1);

      // The distinguishing case for the floor: A has been told, B has
      // not. Pruning at A's pushRev would destroy the only record B
      // has that the path was ever deleted.
      writePushCursor(db, { rev: acknowledged, path: null }, "a");
      writePushCursor(db, { rev: 0, path: null }, "b");

      expect(pruneChanges(db, { backends: ["a", "b"] })).toEqual({
        prunedRev: 0,
        rowsFreed: 0,
      });
      expect(tombstoneCount(db)).toBe(1);
    });
  });

  it("records how far the log is pruned and never moves it backwards", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      const acknowledged = currentRev(db);
      writePushCursor(db, { rev: acknowledged, path: null }, "container");
      pruneChanges(db, { backends: ["container"] });
      expect(prunedRev(db)).toBe(acknowledged);

      // reconcileWatermarks resets pushRev to 0 whenever the remote
      // has lost state. The rows are already gone, so the mark has to
      // keep describing the log rather than follow the cursor down.
      writePushCursor(db, { rev: 0, path: null }, "container");
      expect(pruneChanges(db, { backends: ["container"] })).toEqual({
        prunedRev: acknowledged,
        rowsFreed: 0,
      });
      expect(prunedRev(db)).toBe(acknowledged);
    });
  });

  it("is idempotent", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      writePushCursor(db, { rev: currentRev(db), path: null }, "container");

      expect(pruneChanges(db, { backends: ["container"] }).rowsFreed).toBe(1);
      expect(pruneChanges(db, { backends: ["container"] }).rowsFreed).toBe(0);
      expect(tombstoneCount(db)).toBe(0);
    });
  });

  it("leaves the tombstone for a path deleted after the floor", async () => {
    await withDB(async (db) => {
      // Delete, recreate, delete again. Only the second tombstone is
      // above the floor, and it is the one that still has to ship.
      await writeThenRemove(db, "/churn.txt", 1);
      writePushCursor(db, { rev: currentRev(db), path: null }, "container");
      await writeThenRemove(db, "/churn.txt", 2);

      pruneChanges(db, { backends: ["container"] });

      expect(tombstoneCount(db)).toBe(1);
      expect(materialiseChange(db, "/churn.txt")).toMatchObject({
        kind: "delete",
        path: "/churn.txt",
      });
    });
  });

  it("does not disturb a stream resuming from the floor", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/acknowledged.txt", 1);
      const floor = currentRev(db);
      await writeThenRemove(db, "/pending.txt", 2);
      writePushCursor(db, { rev: floor, path: null }, "container");
      pruneChanges(db, { backends: ["container"] });

      // The backend at the floor is owed everything above it, and
      // nothing it is owed was pruned.
      const entries = await drain(coalesceChanges(db, { rev: floor, path: null }));
      expect(entries.map((e) => e.path)).toContain("/pending.txt");
    });
  });

  it("bounds the table under repeated build-and-clean churn", async () => {
    await withDB(async (db) => {
      // The workload from the issue: an agent loop that builds a tree
      // and removes it, over and over. A recursive delete stamps one
      // tombstone per path in the subtree, so without a prune every
      // cycle adds rows permanently.
      let unpruned = 0;
      for (let cycle = 0; cycle < 8; cycle += 1) {
        mkdir(db, "/build/pkg", { recursive: true }, () => cycle + 1);
        await writeFile(db, "/build/pkg/index.js", "x", {}, () => cycle + 1);
        await writeFile(db, "/build/pkg/README.md", "x", {}, () => cycle + 1);
        rm(db, "/build", { recursive: true });
        unpruned = tombstoneCount(db);

        writePushCursor(db, { rev: currentRev(db), path: null }, "container");
        pruneChanges(db, { backends: ["container"] });
      }
      // Cumulative history would be four tombstones per cycle. What
      // the table actually tracks is live delete activity, which an
      // acknowledged cycle reduces to nothing.
      expect(unpruned).toBe(4);
      expect(tombstoneCount(db)).toBe(0);
    });
  });
});

describe("assertChangesNotTruncated", () => {
  it("passes on an unpruned store", async () => {
    await withDB(async (db) => {
      expect(() => assertChangesNotTruncated(db, { rev: 3, path: null })).not.toThrow();
    });
  });

  it("throws ECHANGES_TRUNCATED for a cursor below the prune floor", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      const floor = currentRev(db);
      writePushCursor(db, { rev: floor, path: null }, "container");
      pruneChanges(db, { backends: ["container"] });

      let caught: unknown;
      try {
        assertChangesNotTruncated(db, { rev: floor - 1, path: null });
      } catch (err) {
        caught = err;
      }
      expect((caught as { code?: string })?.code).toBe("ECHANGES_TRUNCATED");
    });
  });

  it("admits a cursor sitting exactly at the floor", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      const floor = currentRev(db);
      writePushCursor(db, { rev: floor, path: null }, "container");
      pruneChanges(db, { backends: ["container"] });

      // Everything this cursor is owed is strictly above the floor,
      // and none of that was pruned.
      expect(() => assertChangesNotTruncated(db, { rev: floor, path: null })).not.toThrow();
    });
  });

  it("admits a rev-0 cursor, which is asking for a full baseline", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      writePushCursor(db, { rev: currentRev(db), path: null }, "container");
      pruneChanges(db, { backends: ["container"] });

      expect(() => assertChangesNotTruncated(db, 0)).not.toThrow();
      await expect(drain(coalesceChanges(db, 0))).resolves.toBeInstanceOf(Array);
    });
  });

  it("refuses the coalesce stream rather than serving it incomplete", async () => {
    await withDB(async (db) => {
      await writeThenRemove(db, "/gone.txt", 1);
      const floor = currentRev(db);
      await writeFile(db, "/kept.txt", "x", {}, () => 2);
      writePushCursor(db, { rev: floor, path: null }, "container");
      pruneChanges(db, { backends: ["container"] });

      // Serving this cursor would hand back /kept.txt while the
      // /gone.txt tombstone it also owes is gone — the receiver would
      // keep a file this store considers deleted.
      await expect(drain(coalesceChanges(db, { rev: floor - 1, path: null }))).rejects.toThrow(
        /pruned through rev/,
      );
    });
  });
});

describe("prunableRev with a partly drained rev", () => {
  // A recursive delete stamps every removed path with one rev, and a
  // bounded push batch can stop in the middle of it. The cursor then
  // reads {rev: R, path: "<somewhere inside R>"}, and the legacy
  // pushRev watermark reads a bare R — which would license pruning
  // the whole of rev R while part of it is still owed.
  async function buildAndRemoveTree(db: Parameters<Parameters<typeof withDB>[0]>[0]) {
    mkdir(db, "/build/pkg", { recursive: true }, () => 1);
    await writeFile(db, "/build/pkg/index.js", "x", {}, () => 1);
    await writeFile(db, "/build/pkg/README.md", "x", {}, () => 1);
    rm(db, "/build", { recursive: true });
  }

  it("holds the floor below a rev the backend has only partly received", async () => {
    await withDB(async (db) => {
      await buildAndRemoveTree(db);
      const rev = currentRev(db);
      const paths = db
        .all<{ path: string }>("SELECT path FROM vfs_changes ORDER BY path")
        .map((r) => r.path);
      expect(paths.length).toBeGreaterThan(1);

      // Stopped partway through rev `rev`, at the first path.
      writePushCursor(db, { rev, path: paths[0] }, "container");

      expect(prunableRev(db, ["container"])).toBe(rev - 1);
      // The floor lands one rev below, so the sweep is a no-op: the
      // log is marked pruned through everything already drained and
      // the partly sent rev is left intact.
      expect(pruneChanges(db, { backends: ["container"] })).toEqual({
        prunedRev: rev - 1,
        rowsFreed: 0,
      });
      // Every tombstone survives, including the ones after the cursor
      // that the backend has not been told about yet.
      expect(db.scalar<number>("SELECT COUNT(*) FROM vfs_changes")).toBe(paths.length);
    });
  });

  it("still delivers the unsent tail of a partly drained rev", async () => {
    await withDB(async (db) => {
      await buildAndRemoveTree(db);
      const rev = currentRev(db);
      const paths = db
        .all<{ path: string }>("SELECT path FROM vfs_changes ORDER BY path")
        .map((r) => r.path);
      const cursor = { rev, path: paths[0] };
      writePushCursor(db, cursor, "container");
      pruneChanges(db, { backends: ["container"] });

      // Resuming from the cursor must still yield the deletes above it.
      const delivered = (await drain(coalesceChanges(db, cursor)))
        .filter((e) => e.kind === "delete")
        .map((e) => e.path);
      for (const path of paths.slice(1)) {
        expect(delivered, `tombstone for ${path} was lost`).toContain(path);
      }
    });
  });

  it("prunes the rev once the backend has drained all of it", async () => {
    await withDB(async (db) => {
      await buildAndRemoveTree(db);
      const rev = currentRev(db);
      writePushCursor(db, { rev, path: null }, "container");

      expect(prunableRev(db, ["container"])).toBe(rev);
      expect(pruneChanges(db, { backends: ["container"] }).rowsFreed).toBeGreaterThan(0);
      expect(db.scalar<number>("SELECT COUNT(*) FROM vfs_changes")).toBe(0);
    });
  });
});
