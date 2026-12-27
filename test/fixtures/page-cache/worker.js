// A bare object with the page table, for test/page-cache.test.ts.
import { DurableObject } from "cloudflare:workers";
import { evictPages, PAGE_COST } from "../../../src/page-cache";
export class T extends DurableObject {
  async fetch() {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE pages (id INTEGER PRIMARY KEY, data BLOB NOT NULL)");
    const empty = sql.databaseSize;
    const put = (from, n) => { for (let i = 0; i < n; i++) sql.exec("INSERT INTO pages VALUES (?, ?)", from + i, new Uint8Array(65536).fill(7)); };
    const SEG = 2 ** 41;
    put(0, 300); put(1000, 100); put(2000, 100); put(SEG, 100); // base + pinned, stale, current layer, segment
    const n = (a, b) => sql.exec("SELECT COUNT(*) AS n FROM pages WHERE id >= ? AND id < ?", a, b).one().n;
    const count = () => ({ base: n(0, 290), pinned: n(290, 300), stale: n(1000, 2000), layer: n(2000, 3000), seg: n(SEG, SEG + 100), size: sql.databaseSize });
    const ranges = [[1000, 2000], [0, 290], [SEG, SEG + 90]];
    const full = count();
    const perPage = (full.size - empty) / 600;
    const to = (max) => { let g; while (sql.databaseSize > max && (g = evictPages(sql, ranges, max)) > 0) {} return count(); };
    const a = to(full.size - 50 * PAGE_COST);
    const b = to(full.size - 200 * PAGE_COST);
    const c = to(0);
    const again = evictPages(sql, ranges, 0);
    put(5000, 100);
    return Response.json({ perPage, PAGE_COST, full, a, b, c, again, refilled: sql.databaseSize });
  }
}
export default { fetch: (r, env) => env.T.getByName("t").fetch(r) };
