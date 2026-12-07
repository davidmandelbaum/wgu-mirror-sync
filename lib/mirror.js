// Nightly mirror of the city datasets this app queries by building, lot, job or license (speed plan step 3,
// 2026-12-05). scripts/mirror-sync.mjs copies each dataset into Cloudflare R2 as gzipped shard files, one set per lookup
// key; soda() asks queryMirror() first during a mirror-backed lookup and goes live when it returns null (dataset not
// mirrored, query shape the evaluator doesn't handle, no key in the query, mirror stale or unreachable).
// Radius and street searches (311, DOT, nearby new buildings) can't be keyed this way and always go live.
import zlib from "node:zlib";
import { r2Client } from "./r2.js";
import { keyTerms, runQuery, Unsupported } from "./soql.js";

export const MIRROR_PREFIX = "v1";
// dataset → { name: [columns] }: each key gets its own shard set. Columns must be ones the app tests with = or IN.
export const MIRROR_DATASETS = {
  "rbx6-tga4": { bin: ["bin"], bbl: ["borough", "block", "lot"], house: ["borough", "house_no"], job: ["job_filing_number"] }, // DOB NOW permits
  "w9ak-ipjd": { bin: ["bin"], block: ["borough", "block"], job: ["job_filing_number"] }, // DOB NOW filings
  "dm9a-ab7w": { bin: ["bin"] }, // electrical
  "g76y-dcqj": { bin: ["bin"] }, // after-hours variances
  "eabe-havv": { bin: ["bin"], house: ["house_number"] }, // DOB complaints
  "6bgk-3dad": { bin: ["bin"] }, // ECB violations
  "3h2n-5cm9": { bin: ["bin"] }, // DOB violations
  "i296-73x5": { bin: ["bin"] }, // stalled sites
  "pkdm-hqz6": { bin: ["bin"], job: ["job_filing_name"] }, // DOB NOW C of O
  "bs8b-p36w": { bin: ["bin_number"], job: ["job_number"] }, // BIS C of O
  "ic3t-wcy2": { bin: ["bin__"], job: ["job__"], house: ["borough", "house__"] }, // BIS job filings
  "ipu4-2q9a": { bbl: ["borough", "block", "lot"], job: ["job__"] }, // BIS permits
  "vq35-j9qm": { bin: ["bin"], bbl: ["bbl"] }, // asbestos
  "dpm2-m9mq": { bbl: ["borough", "block", "lot"] }, // landmarks permits
  "xubg-57si": { bin: ["bin"] }, // facade inspections
  "kfp4-dz4h": { bin: ["bin"] }, // elevator jobs
  "t8hj-ruu2": { lic: ["license_number"] }, // contractor licenses
  "8586-3zfm": { bin: ["bin"] }, // SCA active projects
  "wg9x-4ke6": { bbl: ["borough_block_lot"] }, // schools
  "2xh6-psuq": { pbi: ["project_building_identifier"] }, // SCA schedules
  "hgx4-8ukb": { id: ["project_id"] }, // ZAP projects
  "2iga-a6mk": { id: ["project_id"], bbl: ["bbl"] }, // ZAP project BBLs
  "64uk-42ks": { bbl: ["bbl"] }, // PLUTO
  "5zhs-2jue": { bin: ["bin"] }, // building footprints (the map's outline)
  "uvw5-9znb": { district: ["district"] }, // council members
  "ruf7-3wgc": { cb: ["community_board_1"] }, // community boards
};

// Key values are compared loosely (case, spaces, leading zeros) so a shard always holds every row an exact test could
// match; the evaluator then applies the query's real test.
// Borough names from any of the city's spellings ("2", "BX", "BRONX").
export const normBoro = (b) => ({ "1": "Manhattan", "2": "Bronx", "3": "Brooklyn", "4": "Queens", "5": "Staten Island", MN: "Manhattan", BX: "Bronx", BK: "Brooklyn", QN: "Queens", SI: "Staten Island" })[String(b ?? "").trim().toUpperCase()] || String(b ?? "").trim().toLowerCase().replace(/\b\w/g, (c) => c.toUpperCase());
// Datasets whose per-borough row counts the sync records (boroRows), so a borough the city dropped before a copy shows.
export const BORO_COUNT = { "w9ak-ipjd": "borough", "rbx6-tga4": "borough" };
export const normKey = (v) => String(v ?? "").trim().toUpperCase().replace(/\s+/g, " ").replace(/^0+(?=[0-9A-Z])/, "").replace(/\.0+$/, "");
export function shardOf(key, n) {
  let h = 0x811c9dc5;
  for (let i = 0; i < key.length; i++) { h ^= key.charCodeAt(i); h = Math.imul(h, 0x01000193); }
  return (h >>> 0) % n;
}
export const shardPath = (ds, keyName, i) => `${MIRROR_PREFIX}/${ds}/${keyName}/${String(i).padStart(4, "0")}.json.gz`;

// ---- reader (site side) ----
// The manifest must be from a sync in the last 36 h; each dataset's own copy may be older (a weekly refresh of the big
// republished ones) up to MAX_DATASET_AGE_H. The live refresh behind the page corrects anything since.
const MANIFEST_TTL_MS = 5 * 60 * 1000, MAX_AGE_H = +(process.env.MIRROR_MAX_AGE_H || 36), MAX_DATASET_AGE_H = +(process.env.MIRROR_MAX_DATASET_AGE_H || 8 * 24), MAX_HELD_AGE_H = 30 * 24;
let manifest = { at: 0, value: null, p: null };
// Warm serverless instances reuse what one lookup fetched, but a parsed shard holds every key in it (up to ~7 MB raw for
// ic3t): the cache keeps only the rows of keys actually asked for, and in-flight fetches are shared by concurrent queries.
const shardCache = new Map(); // path → { at, keys: Map(normKey → rows) }
const inflight = new Map(); // path → Promise<parsed shard>
const SHARD_CACHE_MAX = 2000, SHARD_TTL_MS = 30 * 60 * 1000;
let client;
const r2 = () => (client === undefined ? (client = r2Client("site")) : client);

// The manifest, if the mirror is usable: written last by each sync, and recent. Each dataset also carries its own
// complete flag (its copy matched the city's row count), checked in queryMirror.
export async function mirrorManifest() {
  // Tests: a saved manifest from a file instead of R2.
  if (process.env.MIRROR_MANIFEST_FILE) return (manifest.value ??= JSON.parse((await import("node:fs")).readFileSync(process.env.MIRROR_MANIFEST_FILE, "utf8")));
  if (!r2() || process.env.MIRROR_OFF) return null;
  if (Date.now() - manifest.at < MANIFEST_TTL_MS) return manifest.value;
  manifest.p ??= r2().get(`${MIRROR_PREFIX}/manifest.json`, { timeoutMs: 3000 }).then((b) => {
    const m = b ? JSON.parse(String(b)) : null;
    const ok = m && m.syncedAt && (Date.now() - Date.parse(m.syncedAt)) / 3600e3 < MAX_AGE_H;
    manifest = { at: Date.now(), value: ok ? m : null, p: null };
    return manifest.value;
  }).catch(() => { manifest = { at: Date.now() - MANIFEST_TTL_MS + 30000, value: null, p: null }; return null; });
  return manifest.p;
}

// The manifest as stored, without the age check (admin dashboard and health check: a stale copy is what they report).
export async function rawManifest() {
  if (process.env.MIRROR_MANIFEST_FILE) return JSON.parse((await import("node:fs")).readFileSync(process.env.MIRROR_MANIFEST_FILE, "utf8"));
  if (!r2()) return null;
  const b = await r2().get(`${MIRROR_PREFIX}/manifest.json`, { timeoutMs: 4000 });
  return b ? JSON.parse(String(b)) : null;
}

async function shardRows(path, k) {
  const c = shardCache.get(path);
  if (c && Date.now() - c.at < SHARD_TTL_MS && c.keys.has(k)) return c.keys.get(k);
  let p = inflight.get(path);
  if (!p) {
    p = r2().get(path, { timeoutMs: 6000 }).then((b) => (b ? JSON.parse(zlib.gunzipSync(b)) : {}));
    inflight.set(path, p);
    p.catch(() => {}).finally(() => inflight.delete(path));
  }
  const rows = (await p)[k] || [];
  let e = shardCache.get(path);
  if (!e || Date.now() - e.at >= SHARD_TTL_MS) {
    shardCache.delete(path);
    shardCache.set(path, (e = { at: Date.now(), keys: new Map() }));
    if (shardCache.size > SHARD_CACHE_MAX) shardCache.delete(shardCache.keys().next().value);
  }
  e.keys.set(k, rows);
  return rows;
}

// A dataset's copy the site can answer from: complete, mirrored, and recent enough (held copies: 30 days).
export const usableCopy = (m, d) => { const v = m?.datasets?.[d]; return !!(v?.complete && MIRROR_DATASETS[d] && (Date.now() - Date.parse(v.at)) / 3600e3 <= (v.held ? MAX_HELD_AGE_H : MAX_DATASET_AGE_H)); };

// Datasets whose copy is being held because the city's own dataset lost rows: { dataset: { since, at, copyRows, cityRows } }.
export function heldDatasets(m) {
  const out = {};
  for (const [d, v] of Object.entries(m?.datasets || {})) if (v?.held && v.complete && MIRROR_DATASETS[d] && (Date.now() - Date.parse(v.at)) / 3600e3 <= MAX_HELD_AGE_H) out[d] = { ...v.held, at: v.at };
  return out;
}

// Rows for a query from the mirror, or null to go live. Throws only on R2 errors (the caller goes live then too).
export async function queryMirror(dataset, params, m) {
  const keys = MIRROR_DATASETS[dataset], ds = m?.datasets?.[dataset];
  // A held copy (the city's own dataset lost rows; scripts/mirror-sync.mjs) stays usable for 30 days: it beats the city's.
  if (!keys || !ds?.complete || (Date.now() - Date.parse(ds.at)) / 3600e3 > (ds.held ? MAX_HELD_AGE_H : MAX_DATASET_AGE_H)) return null;
  let kt;
  try { kt = keyTerms(params); } catch (e) { if (e instanceof Unsupported) return null; throw e; }
  const eq = new Map();
  for (const t of kt.terms) if (!eq.has(t.col) || t.values.length < eq.get(t.col).length) eq.set(t.col, t.values);
  // Lookups: the key whose columns are all pinned by the query, fewest key values first.
  let lookups = null;
  for (const [name, cols] of Object.entries(keys)) {
    if (!ds.shards?.[name] || !cols.every((c) => eq.has(c))) continue;
    let combos = [[]];
    for (const c of cols) combos = combos.flatMap((pre) => eq.get(c).map((v) => [...pre, normKey(v)]));
    if (combos.length > 60) continue;
    const l = combos.map((vals) => ({ name, k: vals.join("|") }));
    if (!lookups || l.length < lookups.length) lookups = l;
  }
  // Or one top-level OR whose branches each pin a single-column key (asbestos: bin = X OR bbl = Y).
  if (!lookups) for (const alts of kt.ors) {
    const l = [];
    for (const a of alts) {
      const name = Object.keys(keys).find((n) => keys[n].length === 1 && keys[n][0] === a.col && ds.shards?.[n]);
      if (!name) { l.length = 0; break; }
      for (const v of a.values) l.push({ name, k: normKey(v) });
    }
    if (l.length && l.length <= 60) { lookups = l; break; }
  }
  if (!lookups) return null;
  const files = await Promise.all(lookups.map(({ name, k }) => shardRows(shardPath(dataset, name, shardOf(k, ds.shards[name])), k)));
  const seen = new Set(), rows = [];
  for (const f of files) for (const r of f) if (!seen.has(r[":id"])) { seen.add(r[":id"]); rows.push(r); }
  try { return runQuery(rows, params, ds.types || {}); } catch (e) { if (e instanceof Unsupported) return null; throw e; }
}
