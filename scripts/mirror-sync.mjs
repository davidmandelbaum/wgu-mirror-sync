// Nightly copy of the city datasets in lib/mirror.js into Cloudflare R2 (speed plan step 3, 2026-12-05).
//
//   node scripts/mirror-sync.mjs [--full] [--only rbx6-tga4,w9ak-ipjd] [--work <dir>]
//
// Needs R2_ACCOUNT_ID, R2_BUCKET, R2_SYNC_ACCESS_KEY_ID, R2_SYNC_SECRET_ACCESS_KEY; SOCRATA_SYNC_APP_TOKEN if set
// (without one the city throttles harder, so pages are fetched one at a time with retries).
// Each dataset is downloaded from the same /resource/<id>.json endpoint the site queries (with :id and :updated_at), so
// mirrored rows are byte-for-byte what a live query returns. A dataset is refreshed in full when it has no copy yet,
// on --full (the weekly run, which also clears rows the city deleted), or when the city republished it (most rows
// changed); otherwise only rows changed since the last run are merged into their shards. The manifest is written last,
// and the site only uses a dataset whose copy matched the city's row count.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import crypto from "node:crypto";
import readline from "node:readline";
import { r2Client } from "../lib/r2.js";
import { MIRROR_DATASETS, MIRROR_PREFIX, normKey, shardOf, shardPath, BORO_COUNT, normBoro } from "../lib/mirror.js";

const SODA = process.env.MIRROR_TEST_SODA || "https://data.cityofnewyork.us"; // test override: a server that fails
const args = process.argv.slice(2);
const FULL = args.includes("--full");
const HEAVY_WEEKLY = (process.env.MIRROR_HEAVY || "nightly") === "weekly";
// A city count this far below the last copy holds the copy instead of replacing it (see syncOne); --accept-drop
// w9ak-ipjd,... takes a real deletion.
const MAX_DROP = +(process.env.MIRROR_MAX_DROP || 0.1);
const ACCEPT_DROP = args.includes("--accept-drop") ? args[args.indexOf("--accept-drop") + 1].split(",") : [];
const ONLY = args.includes("--only") ? args[args.indexOf("--only") + 1].split(",") : null;
const WORK = args.includes("--work") ? args[args.indexOf("--work") + 1] : fs.mkdtempSync(path.join(os.tmpdir(), "wgu-mirror-"));
fs.mkdirSync(WORK, { recursive: true });
const PAGE = 50000, TARGET_SHARD_BYTES = 2 * 1024 * 1024, MAX_SHARDS = 1024;
const r2 = r2Client("sync");
if (!r2) { console.error("R2 keys missing"); process.exit(1); }
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

async function getJSON(url, tries = 8) {
  let last;
  for (let i = 0; i < tries; i++) {
    try {
      const headers = { accept: "application/json", "user-agent": "Mozilla/5.0 (whats-going-up mirror sync)" };
      if (process.env.SOCRATA_SYNC_APP_TOKEN) headers["X-App-Token"] = process.env.SOCRATA_SYNC_APP_TOKEN;
      const r = await fetch(url, { headers, signal: AbortSignal.timeout(300000) });
      const t = await r.text();
      if (r.ok) return JSON.parse(t);
      last = new Error(`${r.status} ${t.slice(0, 160)}`);
      if (r.status < 500 && r.status !== 429 && !/service-unavailable/.test(t)) break;
    } catch (e) { last = e; }
    await new Promise((res) => setTimeout(res, Math.min(60000, 3000 * 2 ** i)));
  }
  throw last;
}
const q = (ds, params) => `${SODA}/resource/${ds}.json?` + new URLSearchParams(params).toString();
const count = async (ds, where) => +(await getJSON(q(ds, { $select: "count(*) AS n", ...(where ? { $where: where } : {}) })))[0].n;

// Pages through rows (in :id order) and hands each page to fn.
async function download(ds, where, fn) {
  let last = null, n = 0;
  for (;;) {
    const w = [where, last && `:id > '${last}'`].filter(Boolean).join(" AND ");
    const rows = await getJSON(q(ds, { $select: ":*,*", $order: ":id", $limit: PAGE, ...(w ? { $where: w } : {}) }));
    if (!rows.length) break;
    await fn(rows);
    n += rows.length;
    last = rows.at(-1)[":id"];
    if (rows.length < PAGE) break;
  }
  return n;
}
// Keep :id and :updated_at (row order, merging); drop Socrata's other system fields.
const slim = (r) => { delete r[":created_at"]; delete r[":version"]; return r; };
const md5 = (b) => crypto.createHash("md5").update(b).digest("hex");
const keyOf = (row, cols) => cols.map((c) => normKey(row[c])).join("|");

async function putShards(ds, name, lo, hi, shards, existing) {
  let put = 0;
  for (let i = lo; i < hi; i++) {
    const obj = shards[i] || {};
    for (const k in obj) obj[k].sort((a, b) => (a[":id"] < b[":id"] ? -1 : 1));
    const gz = zlib.gzipSync(JSON.stringify(obj), { level: 9 });
    const p = shardPath(ds, name, i);
    if (existing.get(p) === md5(gz)) continue;
    wrote.add(ds);
    await r2.put(p, gz, "application/gzip");
    put++;
  }
  return put;
}

async function fullSync(ds, keys, prev) {
  const file = path.join(WORK, ds + ".ndjson");
  const out = fs.createWriteStream(file);
  let bytes = 0, got = 0;
  // Per-borough row counts (2026-12-07): the site compares a pair's copies to show a borough the city dropped before
  // this copy was taken (lib/health.js copyGaps).
  const bcol = BORO_COUNT[ds], boroRows = bcol ? {} : undefined;
  const n = await download(ds, null, async (rows) => {
    let s = "";
    for (const r of rows) { if (bcol) { const b = normBoro(r[bcol]) || "?"; boroRows[b] = (boroRows[b] || 0) + 1; } const l = JSON.stringify(slim(r)); bytes += l.length; s += l + "\n"; }
    if (!out.write(s)) await new Promise((r) => out.once("drain", r));
    got += rows.length; if (got % 500000 < PAGE) log(ds, "downloaded", got);
  });
  await new Promise((r) => out.end(r));
  const shardCounts = {};
  let puts = 0;
  for (const [name, cols] of Object.entries(keys)) {
    const N = Math.min(MAX_SHARDS, 2 ** Math.max(0, Math.ceil(Math.log2(Math.max(1, bytes / TARGET_SHARD_BYTES)))));
    shardCounts[name] = N;
    // Group in passes of up to 256 shards so memory stays near 512 MB however big the dataset.
    const existing = new Map((await r2.list(`${MIRROR_PREFIX}/${ds}/${name}/`)).map((o) => [o.key, o.etag]));
    for (let lo = 0; lo < N; lo += 256) {
      const hi = Math.min(N, lo + 256), shards = {};
      const rl = readline.createInterface({ input: fs.createReadStream(file), crlfDelay: Infinity });
      for await (const line of rl) {
        if (!line) continue;
        const row = JSON.parse(line), k = keyOf(row, cols), i = shardOf(k, N);
        if (i < lo || i >= hi) continue;
        ((shards[i] ??= {})[k] ??= []).push(row);
      }
      puts += await putShards(ds, name, lo, hi, shards, existing);
    }
    // Shards left over from a larger shard count would never be read; remove them.
    for (const p of existing.keys()) { const i = +p.match(/(\d+)\.json\.gz$/)[1]; if (i >= N) await r2.del(p); }
    log(ds, name, N, "shards");
  }
  fs.rmSync(file, { force: true });
  return { rows: n, bytes, shards: shardCounts, puts, mode: "full", ...(boroRows ? { boroRows } : {}) };
}

async function incremental(ds, keys, prev, since) {
  const changed = [];
  const n = await download(ds, `:updated_at > '${since}'`, async (rows) => { for (const r of rows) changed.push(slim(r)); });
  let puts = 0;
  for (const [name, cols] of Object.entries(keys)) {
    const N = prev.shards[name], by = new Map();
    for (const r of changed) { const k = keyOf(r, cols), i = shardOf(k, N); if (!by.has(i)) by.set(i, []); by.get(i).push([k, r]); }
    const ids = [...by.keys()];
    for (let j = 0; j < ids.length; j += 16) {
      await Promise.all(ids.slice(j, j + 16).map(async (i) => {
        const p = shardPath(ds, name, i), b = await r2.get(p);
        const obj = b ? JSON.parse(zlib.gunzipSync(b)) : {};
        const upd = new Set(by.get(i).map(([, r]) => r[":id"]));
        for (const k in obj) { obj[k] = obj[k].filter((r) => !upd.has(r[":id"])); if (!obj[k].length) delete obj[k]; }
        for (const [k, r] of by.get(i)) (obj[k] ??= []).push(r);
        for (const k in obj) obj[k].sort((a, b) => (a[":id"] < b[":id"] ? -1 : 1));
        wrote.add(ds);
        await r2.put(p, zlib.gzipSync(JSON.stringify(obj), { level: 9 }), "application/gzip");
        puts++;
      }));
    }
  }
  return { ...prev, changed: n, puts, mode: "incremental" };
}

const prevBuf = await r2.get(`${MIRROR_PREFIX}/manifest.json`);
const prev = prevBuf ? JSON.parse(String(prevBuf)) : { datasets: {} };
// --if-stale H (the workflow's backup schedule, 2026-12-07): GitHub started the 3:15 AM run 9 hours late on 2026-12-06,
// so a second daily trigger runs only when the last finished run is older than H hours (or never finished).
if (args.includes("--if-stale")) {
  const h = +args[args.indexOf("--if-stale") + 1] || 20, age = prev.syncedAt ? (Date.now() - Date.parse(prev.syncedAt)) / 3600e3 : Infinity;
  if (age < h) { console.log(`last run finished ${age.toFixed(1)} h ago (under ${h} h): nothing to do`); process.exit(0); }
  console.log(`last run finished ${Number.isFinite(age) ? age.toFixed(1) + " h" : "never"} ago: running the backup sync`);
}
const manifest = { syncedAt: null, startedAt: new Date().toISOString(), datasets: { ...prev.datasets } };
const started = new Date(Date.now() - 2 * 3600e3).toISOString().slice(0, 19); // a 2 h overlap covers clock skew and slow city updates
// Three datasets at a time (the city's API answers each download at about 1.5 MB/s with a token).
const queue = Object.entries(MIRROR_DATASETS).filter(([ds]) => !ONLY || ONLY.includes(ds));
const CONC = +(process.env.MIRROR_CONCURRENCY || 3);
// Datasets whose copy has been written to this run (a failure after that leaves a half-written copy).
const wrote = new Set();
// Failures the city's servers or Cloudflare cause, which clear on their own (2026-12-07: DOB after-hours variances got
// 503s for minutes and failed the run, so GitHub emailed David about something nobody could act on).
const TRANSIENT = /\b50[0234]\b|service-unavailable|InternalError|timed? ?out|aborted|ECONNRESET|ETIMEDOUT|fetch failed|socket|other side closed/i;
const retry = [], failures = new Map(); // this run's failures: dataset -> { message, transient }
await Promise.all(Array.from({ length: CONC }, async () => { for (let job; (job = queue.shift()); ) await syncOne(...job); }));
// One more try, a few minutes later, for datasets that failed on a passing error. A half-written copy is included (since
// 2026-12-29, when one stayed unusable for a day): it's copied again in full, and shards already written are skipped.
if (retry.length) {
  log("retrying shortly:", retry.map(([ds]) => ds).join(", "));
  await new Promise((r) => setTimeout(r, +(process.env.MIRROR_RETRY_MS || 180000)));
  for (const job of retry.splice(0)) await syncOne(...job, true);
}
async function syncOne(ds, keys, isRetry = false) {
  // A retry after a half-written copy starts from the failure's entry (complete: false), which forces a full copy and
  // never holds the half-written one. After a failure before writing, that entry is the untouched old copy.
  const t0 = Date.now(), old = isRetry ? manifest.datasets[ds] : prev.datasets[ds];
  try {
    const meta = await getJSON(`${SODA}/api/views/${ds}.json`);
    const types = Object.fromEntries(meta.columns.map((c) => [c.fieldName, c.dataTypeName]));
    const total = await count(ds);
    // Hold the last good copy when the city's row count drops sharply: 2026-12-05 DOB NOW filings lost the Bronx, Staten
    // Island and most of Queens (991,628 rows to 694,916) and a full sync copied the loss; on 2026-11-15 the same dataset
    // lost most rows too. The site keeps serving the held copy, dated, until the city's count comes back.
    // goodRows is the last count that wasn't a drop, kept through failed and short runs: on 2026-12-06 a half-written run
    // marked DOB complaints incomplete, the city then dropped it from 3,162,506 rows to 1,255,993, and with no complete copy
    // to hold the next run copied the loss without any record that it was one.
    const accept = ACCEPT_DROP.includes(ds);
    const base = accept ? null : old?.goodRows ?? old?.held?.copyRows ?? old?.cityRows ?? old?.rows;
    const drop = !!(base && total < (1 - MAX_DROP) * base);
    // Hold only a copy that is itself good (near the good count); a copy that already lost rows can't be held.
    if (drop && old?.complete && (old.held || (old.rows ?? 0) >= (1 - MAX_DROP) * base)) {
      manifest.datasets[ds] = { ...old, goodRows: base, held: { since: old.held?.since || new Date().toISOString(), copyRows: old.held?.copyRows ?? old.rows ?? base, cityRows: total, checkedAt: new Date().toISOString() } };
      log(ds, "HELD", `city has ${total} rows, the copy ${base}: keeping the copy from ${old.at}`);
      failures.delete(ds);
      return;
    }
    const sameKeys = old && JSON.stringify(Object.keys(old.shards || {})) === JSON.stringify(Object.keys(keys));
    // Small datasets (under 500k rows, a few minutes) are copied whole every night, which also drops rows the city
    // deleted (DOB NOW elevator jobs lost 1,400 rows overnight on 2026-12-05).
    // After a hold, a full copy: rows the city dropped and restored may keep their old :updated_at.
    // Also full when the city's count has grown well past the copy's: rows restored after an outage (the 2026-12-05 DOB NOW
    // loss was copied before the hold existed) can keep their old :updated_at, so an incremental run would never fetch them.
    const grew = old?.rows && total > 1.05 * old.rows;
    let mode = FULL || !old?.complete || old?.held || grew || !sameKeys || total < 500000 ? "full" : "incremental";
    let since = old?.from;
    if (mode === "incremental") {
      const ch = await count(ds, `:updated_at > '${since}'`);
      // Republished (the city rewrites every row daily: BIS permits and jobs, DOB complaints, electrical): merging
      // would rewrite every shard anyway. With HEAVY=weekly (a private repo's Actions minutes) the big ones are only
      // refreshed on the weekly full run; their copy stays usable meanwhile (lib/mirror.js MAX_DATASET_AGE_H).
      if (ch > 0.25 * total) mode = HEAVY_WEEKLY && total > 1500000 ? "skip" : "full";
    }
    if (mode === "skip") { log(ds, "skipped (republished; refreshed weekly)"); return; }
    const res = mode === "full" ? await fullSync(ds, keys, old) : await incremental(ds, keys, old, since);
    // Complete when the copy has every row the city reports now (a few may land mid-download; the next run merges them).
    const after = await count(ds);
    const have = mode === "full" ? res.rows : null;
    const complete = mode === "full" ? Math.abs(after - have) <= Math.max(50, 0.001 * after) : true;
    // Short: the city's count is still well below the good count and there was no good copy to hold. The site warns
    // (lib/health.js manifestNotices); the good count stays until the city's count comes back near it.
    const stillShort = !!(base && after < (1 - MAX_DROP) * base);
    const shortInfo = stillShort ? { short: { since: old?.short?.since || new Date().toISOString(), goodRows: base, cityRows: after } } : { short: undefined };
    if (stillShort) log(ds, "SHORT", `city has ${after} rows, last good count ${base}: copied (no good copy to hold); the site warns`);
    failures.delete(ds); // a retry that worked
    manifest.datasets[ds] = { ...res, error: undefined, transient: undefined, lastError: undefined, boroRows: res.boroRows ?? old?.boroRows, held: undefined, types, cityRows: after, goodRows: stillShort ? base : after, ...shortInfo, complete, from: started, at: new Date().toISOString(), cityUpdatedAt: meta.rowsUpdatedAt, ms: Date.now() - t0 };
    log(ds, mode, complete ? "ok" : `INCOMPLETE (have ${have}, city ${after})`, JSON.stringify({ rows: res.rows, changed: res.changed, puts: res.puts, s: Math.round((Date.now() - t0) / 1000) }));
  } catch (e) {
    const msg = String(e.message).slice(0, 200), transient = TRANSIENT.test(msg);
    // Nothing written yet: the last copy is untouched, so it stays in use (dated as before) and the error is only noted.
    if (!wrote.has(ds) && old?.complete) {
      log(ds, "FAILED before writing; keeping the copy from", old.at, "-", msg);
      manifest.datasets[ds] = { ...old, lastError: { at: new Date().toISOString(), message: msg, transient } };
    } else {
      log(ds, "FAILED", msg);
      manifest.datasets[ds] = { ...(old || {}), goodRows: old?.goodRows ?? (old?.complete ? old.rows : undefined), complete: false, error: msg, transient, at: new Date().toISOString() };
    }
    failures.set(ds, { message: msg, transient });
    if (transient && !isRetry) retry.push([ds, keys]);
    wrote.delete(ds);
  }
}
// Re-read before writing, so runs over different --only sets (in parallel) don't drop each other's datasets.
const latestBuf = await r2.get(`${MIRROR_PREFIX}/manifest.json`);
const latest = latestBuf ? JSON.parse(String(latestBuf)) : { datasets: {} };
// (Every dataset the latest manifest has, not just this run's list: a run started before a dataset was added to
// lib/mirror.js would otherwise drop it, as on 2026-12-05.)
for (const ds of Object.keys(latest.datasets || {})) if (ONLY && !ONLY.includes(ds)) manifest.datasets[ds] = latest.datasets[ds];
manifest.syncedAt = new Date().toISOString();
manifest.complete = Object.keys(MIRROR_DATASETS).every((d) => manifest.datasets[d]?.complete);
await r2.put(`${MIRROR_PREFIX}/manifest.json`, JSON.stringify(manifest), "application/json");
const bad = Object.keys(MIRROR_DATASETS).filter((d) => !manifest.datasets[d]?.complete);
log("manifest written;", bad.length ? `not complete: ${bad.join(", ")}` : "all datasets complete");
fs.rmSync(WORK, { recursive: true, force: true });
// The run fails (and GitHub emails David) only for errors that need someone: a code bug, a revoked key, a refused
// request. Passing city or Cloudflare errors are only warnings; the health check reports any copy left unusable.
for (const [d, v] of failures) console.log(`::warning::${d}: ${v.message.replace(/[\r\n]/g, " ")}`);
const needsSomeone = [...failures].filter(([, v]) => !v.transient);
if (needsSomeone.length) log("FAILED (not a passing city or Cloudflare error):", needsSomeone.map(([d]) => d).join(", "));
process.exit(needsSomeone.length ? 1 : 0);
