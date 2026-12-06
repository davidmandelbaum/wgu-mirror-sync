// A small SoQL evaluator: runs the subset of Socrata queries this app sends (lib/data.js) against rows held locally, so a
// nightly mirror of a city dataset can answer them without the city's server. Anything outside the subset throws
// Unsupported and the caller goes live. Semantics follow Socrata's: typed comparisons (number columns compare as numbers,
// date columns as timestamps), SQL three-valued logic with nulls, null fields left out of the output, numbers and
// counts as strings. scripts/mirror-check.mjs compares it with the live API query by query.

export class Unsupported extends Error {}

const KW = new Set(["AND", "OR", "NOT", "IN", "LIKE", "IS", "NULL", "BETWEEN", "AS", "ASC", "DESC", "TRUE", "FALSE"]);

function lex(s) {
  const out = [];
  let i = 0;
  while (i < s.length) {
    const c = s[i];
    if (/\s/.test(c)) { i++; continue; }
    if (c === "'") {
      let v = "";
      i++;
      for (;;) {
        if (i >= s.length) throw new Unsupported("unterminated string");
        if (s[i] === "'") { if (s[i + 1] === "'") { v += "'"; i += 2; continue; } i++; break; }
        v += s[i++];
      }
      out.push({ t: "str", v });
      continue;
    }
    const num = s.slice(i).match(/^-?\d+(\.\d+)?/);
    if (num && !/[A-Za-z_]/.test(s[i + num[0].length] || "")) { out.push({ t: "num", v: num[0] }); i += num[0].length; continue; }
    const op = s.slice(i).match(/^(!=|<>|<=|>=|=|<|>|\(|\)|,|\*)/);
    if (op) { out.push({ t: "op", v: op[0] === "<>" ? "!=" : op[0] }); i += op[0].length; continue; }
    const id = s.slice(i).match(/^[:@A-Za-z_][\w@:]*/);
    if (id) {
      const u = id[0].toUpperCase();
      out.push(KW.has(u) ? { t: "kw", v: u } : { t: "id", v: id[0] });
      i += id[0].length;
      continue;
    }
    throw new Unsupported(`can't read "${s.slice(i, i + 10)}"`);
  }
  return out;
}

function parser(tokens) {
  let p = 0;
  const peek = () => tokens[p], next = () => tokens[p++];
  const is = (t, v) => peek() && peek().t === t && (v === undefined || peek().v === v);
  const eat = (t, v) => { if (!is(t, v)) throw new Unsupported(`expected ${v || t} at ${p}`); return next(); };
  function expr() { let a = and(); while (is("kw", "OR")) { next(); a = { k: "or", a, b: and() }; } return a; }
  function and() { let a = not(); while (is("kw", "AND")) { next(); a = { k: "and", a, b: not() }; } return a; }
  function not() { if (is("kw", "NOT")) { next(); return { k: "not", a: not() }; } return cmp(); }
  function cmp() {
    const a = primary();
    let neg = false;
    if (is("kw", "NOT")) { next(); neg = true; }
    let r;
    if (is("kw", "IN")) { next(); eat("op", "("); const list = [primary()]; while (is("op", ",")) { next(); list.push(primary()); } eat("op", ")"); r = { k: "in", a, list }; }
    else if (is("kw", "LIKE")) { next(); r = { k: "like", a, b: primary() }; }
    else if (is("kw", "BETWEEN")) { next(); const lo = primary(); eat("kw", "AND"); r = { k: "between", a, lo, hi: primary() }; }
    else if (!neg && is("kw", "IS")) { next(); let n = false; if (is("kw", "NOT")) { next(); n = true; } eat("kw", "NULL"); return { k: n ? "notnull" : "isnull", a }; }
    else if (!neg && peek()?.t === "op" && ["=", "!=", "<", "<=", ">", ">="].includes(peek().v)) { const op = next().v; return { k: "cmp", op, a, b: primary() }; }
    else if (neg) throw new Unsupported("NOT without IN/LIKE/BETWEEN");
    else return a;
    return neg ? { k: "not", a: r } : r;
  }
  function primary() {
    const t = next();
    if (!t) throw new Unsupported("unexpected end");
    if (t.t === "str") return { k: "lit", v: t.v, lt: "str" };
    if (t.t === "num") return { k: "lit", v: t.v, lt: "num" };
    if (t.t === "kw" && (t.v === "TRUE" || t.v === "FALSE")) return { k: "lit", v: t.v === "TRUE", lt: "bool" };
    if (t.t === "kw" && t.v === "NULL") return { k: "lit", v: null, lt: "null" };
    if (t.t === "op" && t.v === "(") { const e = expr(); eat("op", ")"); return e; }
    if (t.t === "op" && t.v === "*") return { k: "star" };
    if (t.t === "id") {
      if (is("op", "(")) {
        next();
        const args = [];
        if (!is("op", ")")) { args.push(expr()); while (is("op", ",")) { next(); args.push(expr()); } }
        eat("op", ")");
        const f = t.v.toLowerCase();
        if (!["upper", "lower", "starts_with", "count", "min", "max"].includes(f)) throw new Unsupported(`function ${f}`);
        return { k: "fn", f, args };
      }
      return { k: "col", c: t.v };
    }
    throw new Unsupported(`unexpected ${t.v}`);
  }
  return { expr, primary, is, next, eat, done: () => p >= tokens.length, peek };
}

export function parseWhere(s) {
  const P = parser(lex(s));
  const e = P.expr();
  if (!P.done()) throw new Unsupported("trailing tokens in $where");
  return e;
}

function parseSelect(s) {
  const P = parser(lex(s));
  const items = [];
  for (;;) {
    const e = P.expr();
    let alias = null;
    if (P.is("kw", "AS")) { P.next(); alias = P.next().v; }
    items.push({ e, alias });
    if (P.done()) break;
    P.eat("op", ",");
  }
  return items;
}

function parseOrder(s) {
  const P = parser(lex(s));
  const items = [];
  for (;;) {
    const e = P.primary();
    let desc = false;
    if (P.is("kw", "DESC")) { P.next(); desc = true; } else if (P.is("kw", "ASC")) P.next();
    items.push({ e, desc });
    if (P.done()) break;
    P.eat("op", ",");
  }
  return items;
}

// ---- values ----
// A value is { v, t }: t is a column type ("text", "number", "calendar_date", ...), or "str"/"num"/"bool" for literals.
const NUMERIC = new Set(["number", "double", "money", "percent"]);
function normDate(s) {
  const m = String(s).match(/^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2})(?::(\d{2})(?::(\d{2})(\.\d+)?)?)?)?/);
  if (!m) return null;
  return `${m[1]}-${m[2]}-${m[3]}T${m[4] || "00"}:${m[5] || "00"}:${m[6] || "00"}${(m[7] || ".000").padEnd(4, "0").slice(0, 4)}`;
}
function kindOf(a, b) {
  for (const x of [a, b]) if (NUMERIC.has(x.t)) return "num";
  for (const x of [a, b]) if (x.t === "calendar_date" || x.t === "floating_timestamp") return "date";
  if (a.t === "num" && b.t === "num") return "num";
  if (a.t === "bool" || b.t === "bool" || a.t === "checkbox" || b.t === "checkbox") return "bool";
  return "text";
}
function conv(x, kind) {
  if (x.v == null) return null;
  if (kind === "num") { const n = Number(x.v); if (Number.isNaN(n)) throw new Unsupported(`not a number: ${x.v}`); return n; }
  if (kind === "date") { const d = normDate(x.v); if (d == null) throw new Unsupported(`not a date: ${x.v}`); return d; }
  if (kind === "bool") return x.v === true || x.v === "true";
  return String(x.v);
}
function compare(a, b) {
  if (a.v == null || b.v == null) return null;
  const k = kindOf(a, b), x = conv(a, k), y = conv(b, k);
  return x < y ? -1 : x > y ? 1 : 0;
}
const likeRe = new Map();
function like(s, pat) {
  let re = likeRe.get(pat);
  if (!re) { re = new RegExp("^" + pat.replace(/[.*+?^${}()|[\]\\]/g, "\\$&").replace(/%/g, "[\\s\\S]*").replace(/_/g, "[\\s\\S]") + "$"); likeRe.set(pat, re); }
  return re.test(s);
}
const and3 = (a, b) => (a === false || b === false ? false : a === null || b === null ? null : true);
const or3 = (a, b) => (a === true || b === true ? true : a === null || b === null ? null : false);

function evalE(e, row, types) {
  switch (e.k) {
    case "lit": return { v: e.v, t: e.lt };
    case "col": { const v = row[e.c]; if (!(e.c in types) && !e.c.startsWith(":")) throw new Unsupported(`unknown column ${e.c}`); return { v: v === undefined ? null : v, t: types[e.c] || "text" }; }
    case "fn": {
      if (e.f === "upper" || e.f === "lower") { const x = evalE(e.args[0], row, types); if (NUMERIC.has(x.t) || x.t === "calendar_date") throw new Unsupported("upper() on a non-text column"); return { v: x.v == null ? null : e.f === "upper" ? String(x.v).toUpperCase() : String(x.v).toLowerCase(), t: "text" }; }
      if (e.f === "starts_with") { const a = evalE(e.args[0], row, types), b = evalE(e.args[1], row, types); return { v: a.v == null || b.v == null ? null : String(a.v).startsWith(String(b.v)), t: "bool" }; }
      throw new Unsupported(`${e.f}() outside $select`);
    }
    case "and": return { v: and3(evalE(e.a, row, types).v, evalE(e.b, row, types).v), t: "bool" };
    case "or": return { v: or3(evalE(e.a, row, types).v, evalE(e.b, row, types).v), t: "bool" };
    case "not": { const x = evalE(e.a, row, types).v; return { v: x == null ? null : !x, t: "bool" }; }
    case "isnull": return { v: evalE(e.a, row, types).v == null, t: "bool" };
    case "notnull": return { v: evalE(e.a, row, types).v != null, t: "bool" };
    case "cmp": {
      const c = compare(evalE(e.a, row, types), evalE(e.b, row, types));
      if (c === null) return { v: null, t: "bool" };
      return { v: { "=": c === 0, "!=": c !== 0, "<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0 }[e.op], t: "bool" };
    }
    case "in": {
      const a = evalE(e.a, row, types);
      if (a.v == null) return { v: null, t: "bool" };
      let r = false;
      for (const l of e.list) { const c = compare(a, evalE(l, row, types)); if (c === 0) return { v: true, t: "bool" }; if (c === null) r = null; }
      return { v: r, t: "bool" };
    }
    case "like": {
      const a = evalE(e.a, row, types), b = evalE(e.b, row, types);
      if (NUMERIC.has(a.t) || a.t === "calendar_date") throw new Unsupported("LIKE on a non-text column");
      return { v: a.v == null || b.v == null ? null : like(String(a.v), String(b.v)), t: "bool" };
    }
    case "between": {
      const a = evalE(e.a, row, types), lo = compare(a, evalE(e.lo, row, types)), hi = compare(a, evalE(e.hi, row, types));
      return { v: lo === null || hi === null ? null : lo >= 0 && hi <= 0, t: "bool" };
    }
    default: throw new Unsupported(`can't evaluate ${e.k}`);
  }
}

// Simple filters (?bin=123) are equality tests.
function whereOf(params) {
  const parts = [];
  for (const [k, v] of Object.entries(params)) {
    if (k.startsWith("$") || v === undefined) continue;
    if (!/^[A-Za-z_][\w]*$/.test(k)) throw new Unsupported(`odd filter ${k}`);
    parts.push({ k: "cmp", op: "=", a: { k: "col", c: k }, b: { k: "lit", v: String(v), lt: "str" } });
  }
  if (params.$where) parts.push(parseWhere(params.$where));
  return parts.reduce((a, b) => (a ? { k: "and", a, b } : b), null);
}

// The top-level AND terms of a query: [{col, fn, values}] for equality and IN tests on plain or upper() columns.
// lib/mirror.js uses them to find which shard holds the matching rows.
export function keyTerms(params) {
  const out = [], ors = [];
  const w = whereOf(params);
  const visit = (e) => {
    if (!e) return;
    if (e.k === "and") { visit(e.a); visit(e.b); return; }
    const t = term(e);
    if (t) out.push(t);
    else if (e.k === "or") { const alts = []; const flat = (x) => (x.k === "or" ? (flat(x.a), flat(x.b)) : alts.push(term(x))); flat(e); if (alts.every(Boolean)) ors.push(alts); }
  };
  const colOf = (a) => (a.k === "col" ? a.c : a.k === "fn" && a.f === "upper" && a.args[0].k === "col" ? a.args[0].c : null);
  const term = (e) => {
    if (e.k === "cmp" && e.op === "=" && e.b.k === "lit" && colOf(e.a)) return { col: colOf(e.a), values: [e.b.v] };
    if (e.k === "in" && colOf(e.a) && e.list.every((l) => l.k === "lit")) return { col: colOf(e.a), values: e.list.map((l) => l.v) };
    return null;
  };
  visit(w);
  return { terms: out, ors };
}

// Runs a query (the params object soda() builds) over rows. types: { column: dataTypeName }.
export function runQuery(rows, params, types) {
  const where = whereOf(params);
  const sel = params.$select ? parseSelect(params.$select) : null;
  const group = params.$group ? parseSelect(params.$group).map((x) => { if (x.e.k !== "col") throw new Unsupported("$group on an expression"); return x.e.c; }) : null;
  const order = params.$order ? parseOrder(params.$order) : null;
  const limit = params.$limit != null ? +params.$limit : 1000;
  if (params.$offset || params.$q || params.$having) throw new Unsupported("$offset/$q/$having");
  let hit = where ? rows.filter((r) => evalE(where, r, types).v === true) : rows.slice();
  const isAgg = (e) => e.k === "fn" && ["count", "min", "max"].includes(e.f);
  const aggs = sel ? sel.some((x) => isAgg(x.e)) : false;
  let out;
  if (group || aggs) {
    if (!sel) throw new Unsupported("$group without $select");
    for (const x of sel) {
      if (isAgg(x.e) && !x.alias) throw new Unsupported("aggregate without an alias");
      if (!isAgg(x.e) && (x.e.k !== "col" || !(group || []).includes(x.e.c))) throw new Unsupported("non-grouped column");
    }
    const groups = new Map();
    for (const r of hit) { const k = JSON.stringify((group || []).map((c) => r[c] ?? null)); if (!groups.has(k)) groups.set(k, []); groups.get(k).push(r); }
    if (!group && !groups.size) groups.set("[]", []);
    out = [];
    for (const rs of groups.values()) {
      const o = {};
      for (const x of sel) {
        const name = x.alias || x.e.c;
        if (!isAgg(x.e)) { const v = rs[0][x.e.c]; if (v != null) o[name] = v; continue; }
        const arg = x.e.args[0];
        if (x.e.f === "count") { o[name] = String(arg.k === "star" ? rs.length : rs.filter((r) => evalE(arg, r, types).v != null).length); continue; }
        let best = null;
        for (const r of rs) { const v = evalE(arg, r, types); if (v.v == null) continue; if (!best || (x.e.f === "max" ? compare(v, best) > 0 : compare(v, best) < 0)) best = v; }
        if (best) o[name] = best.v;
      }
      out.push(o);
    }
  } else {
    hit.sort((a, b) => (a[":id"] < b[":id"] ? -1 : a[":id"] > b[":id"] ? 1 : 0));
    out = hit;
  }
  if (order) {
    const key = (row, src) => {
      return order.map(({ e }) => {
        if (e.k === "col" && sel) { const s = sel.find((x) => x.alias === e.c); if (s && (group || aggs)) return { v: row[e.c] ?? null, t: isAgg(s.e) && s.e.f === "count" ? "number" : types[s.e.args?.[0]?.c] || "text" }; }
        return evalE(e, src || row, types);
      });
    };
    const keyed = out.map((r) => ({ r, k: key(r) }));
    const cmp = (A, B) => {
      for (let i = 0; i < order.length; i++) {
        const a = A.k[i], b = B.k[i];
        // Postgres order: nulls sort last ascending, first descending.
        if (a.v == null || b.v == null) { if (a.v == null && b.v == null) continue; const c = a.v == null ? 1 : -1; return order[i].desc ? -c : c; }
        const c = compare(a, b);
        if (c) return order[i].desc ? -c : c;
      }
      return 0;
    };
    keyed.sort(cmp);
    // Which of several tied rows make the cut is the city's choice (its tie order can't be derived from the rows): go live.
    if (keyed.length > limit && !cmp(keyed[limit - 1], keyed[limit])) throw new Unsupported("$limit cuts through tied rows");
    out = keyed.map((x) => x.r);
  } else if (out.length > 1 && !group && !aggs) throw new Unsupported("several rows, no $order"); // the city's row order isn't :id order and can't be reproduced; callers take the first row (address, owner, frontage)
  out = out.slice(0, limit);
  if (group || aggs) return out;
  return out.map((r) => {
    if (!sel || (sel.length === 1 && sel[0].e.k === "star")) { const o = {}; for (const k in r) if (k[0] !== ":") o[k] = r[k]; return o; }
    const o = {};
    for (const x of sel) {
      if (x.e.k === "star") { for (const k in r) if (k[0] !== ":") o[k] = r[k]; continue; }
      const name = x.alias || (x.e.k === "col" ? x.e.c : null);
      if (!name) throw new Unsupported("unnamed expression in $select");
      const v = evalE(x.e, r, types).v;
      if (v != null) o[name] = v;
    }
    return o;
  });
}


// Socrata returns rows that tie on every $order key in an internal order that
// can't be derived from the rows (tested 2026-12-05: repeatable, but not :id, :created_at or :updated_at order, which tied
// rows share from bulk loads). So the mirror can't reproduce it; instead soda() puts tied rows in one fixed order (by row
// JSON) on every path, mirror and live alike. Only rows inside a run of identical $order values move; if an $order term
// isn't a column the output keeps, rows come back unchanged. No column types are needed (raw values compared as given).
export function canonTies(rows, params) {
  if (!Array.isArray(rows) || rows.length < 2 || !params.$order) return rows;
  let cols;
  {
    let order, sel;
    try { order = parseOrder(params.$order); sel = params.$select ? parseSelect(params.$select) : null; } catch { return rows; }
    const names = sel && !sel.some((x) => x.e.k === "star") ? new Set(sel.map((x) => x.alias || x.e.c)) : null;
    if (!order.every((o) => o.e.k === "col" && (!names || names.has(o.e.c)))) return rows;
    cols = order.map((o) => o.e.c);
  }
  const tie = (r) => JSON.stringify(cols.map((c) => r[c] ?? null));
  const canon = (r) => JSON.stringify(Object.keys(r).sort().map((k) => [k, r[k]]));
  const out = [];
  for (let i = 0; i < rows.length; ) {
    let j = i + 1;
    const k = tie(rows[i]);
    while (j < rows.length && tie(rows[j]) === k) j++;
    if (j - i > 1) out.push(...rows.slice(i, j).map((r) => ({ r, c: canon(r) })).sort((a, b) => (a.c < b.c ? -1 : a.c > b.c ? 1 : 0)).map((x) => x.r));
    else out.push(rows[i]);
    i = j;
  }
  return out;
}
