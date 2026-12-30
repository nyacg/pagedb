/**
 * The page cache's budget, against a real Durable Object's SQLite (local workerd).
 *   node --import tsx --test test/page-cache.test.ts
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { unstable_dev } from "wrangler";
import { foldBackoffMs, tailDelayMs } from "../src/page-cache";

test("evicts stale layers, then the base, then segments; never pinned pages or the current layer", async () => {
  const dir = "test/fixtures/page-cache";
  const w = await unstable_dev(`${dir}/worker.js`, { config: `${dir}/wrangler.jsonc`, persist: false, logLevel: "error", experimental: { disableExperimentalWarning: true } });
  try {
    const res = await w.fetch("/");
    const r = (await res.json()) as any;
    // What a page really costs is at or just under what the budget assumes.
    assert.ok(r.perPage <= r.PAGE_COST && r.perPage > 65_536, `page costs ${r.perPage}`);
    assert.deepEqual([r.a.base, r.a.seg], [290, 100]);
    assert.ok(r.a.stale >= 45 && r.a.stale <= 50, `stale ${r.a.stale}`);
    assert.deepEqual([r.b.stale, r.b.seg], [0, 100]);
    assert.ok(r.b.base >= 185 && r.b.base <= 190, `base ${r.b.base}`);
    // As far as it can go: only what must stay, and it stops there.
    assert.deepEqual([r.c.stale, r.c.base, r.c.seg, r.c.pinned, r.c.layer, r.again], [0, 0, 10, 10, 100, 0]);
    // Deleting frees room under the limit (databaseSize leaves out free pages) that's reused.
    assert.ok(r.c.size < r.full.size * 0.25, `${r.c.size} of ${r.full.size}`);
    assert.ok(r.refilled < r.full.size * 0.45);
  } finally {
    await w.stop();
  }
});

test("waits grow while folds and ticks fail, up to a cap", () => {
  assert.deepEqual([1, 2, 3, 7, 50].map(foldBackoffMs), [60_000, 120_000, 240_000, 3_600_000, 3_600_000]);
  assert.deepEqual([0, 1, 2, 6, 50].map(tailDelayMs), [10_000, 20_000, 40_000, 600_000, 600_000]);
});
