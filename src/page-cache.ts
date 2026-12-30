/**
 * The SQLite page tier's budget. Every page in it can be read back from R2, so it is a cache:
 * without a bound it grows until the object hits its storage limit, and then every write fails.
 */

/** A page's cost in the database: 64 KiB of data plus SQLite's own (overflow pages, B-tree). */
export const PAGE_COST = 66_200;
/** A Durable Object holds 10 GiB (10.74e9 bytes); never plan past this. */
export const DB_MAX = 10_400_000_000;
/** The page cache is trimmed while the database is bigger than this. */
export const CACHE_MAX = Number((globalThis as { PAGEDB_CACHE_MAX?: number }).PAGEDB_CACHE_MAX ?? 9_500_000_000);
/** Pages deleted per slice (a big delete in one statement times the storage operation out). */
export const EVICT_SLICE = 2000;

/** Page ids [from, to). */
export type Range = [number, number];
type Sql = { exec(q: string, ...args: number[]): { toArray(): Record<string, unknown>[] }; readonly databaseSize: number };

/** Delete up to one slice of cached pages, from the first range that has any, until about `max`
 *  bytes are left. Within a range it starts at a random page: no recency is kept (it would cost
 *  a write per read), so this spreads evictions instead of always hitting the same tables. */
export function evictPages(sql: Sql, ranges: Range[], max: number, random = Math.random): number {
  let left = Math.min(EVICT_SLICE, Math.ceil((sql.databaseSize - max) / PAGE_COST));
  let gone = 0;
  for (const [from, to] of ranges) {
    if (left <= 0) break;
    if (to <= from) continue;
    const mid = from + Math.floor(random() * (to - from));
    for (const [lo, hi] of [[mid, to], [from, mid]]) {
      if (left <= 0 || hi <= lo) continue;
      const n = sql.exec("DELETE FROM pages WHERE id IN (SELECT id FROM pages WHERE id >= ? AND id < ? ORDER BY id LIMIT ?) RETURNING id", lo, hi, left).toArray().length;
      gone += n;
      left -= n;
    }
  }
  return gone;
}

/** Wait after `n` folds in a row that didn't commit: 1 min, doubling to an hour. */
export const foldBackoffMs = (n: number) => Math.min(3_600_000, 60_000 * 2 ** Math.max(0, n - 1));
/** The HN tail's next tick: every 10 s, doubling to 10 min while ticks fail. */
export const tailDelayMs = (fails: number) => Math.min(600_000, 10_000 * 2 ** fails);
