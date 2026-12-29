// Minimal Cloudflare R2 client (S3 API, AWS Signature V4) with no dependencies. Used by the nightly mirror of city
// datasets (scripts/mirror-sync.mjs writes with the R2_SYNC_* key; lib/mirror.js reads with the read-only R2_SITE_* key).
import crypto from "node:crypto";

const hmac = (key, s) => crypto.createHmac("sha256", key).update(s).digest();
const sha = (b) => crypto.createHash("sha256").update(b).digest("hex");
const enc = (s) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => "%" + c.charCodeAt(0).toString(16).toUpperCase());

export function r2Client(kind = "site") {
  const P = kind === "sync" ? "R2_SYNC_" : "R2_SITE_";
  const account = process.env.R2_ACCOUNT_ID, bucket = process.env.R2_BUCKET || "wgu-mirror";
  const id = process.env[P + "ACCESS_KEY_ID"], secret = process.env[P + "SECRET_ACCESS_KEY"];
  if (!account || !id || !secret) return null;
  const host = `${account}.r2.cloudflarestorage.com`;

  async function req(method, key, { body, query = {}, headers = {}, timeoutMs = 20000 } = {}) {
    const now = new Date(), amzDate = now.toISOString().replace(/[-:]|\.\d{3}/g, ""), day = amzDate.slice(0, 8);
    const path = "/" + bucket + (key ? "/" + key.split("/").map(enc).join("/") : "");
    const qs = Object.keys(query).sort().map((k) => `${enc(k)}=${enc(String(query[k]))}`).join("&");
    const payloadHash = body ? sha(body) : sha("");
    const h = { host, "x-amz-content-sha256": payloadHash, "x-amz-date": amzDate, ...Object.fromEntries(Object.entries(headers).map(([k, v]) => [k.toLowerCase(), String(v)])) };
    const names = Object.keys(h).sort();
    const canon = [method, path, qs, names.map((n) => `${n}:${h[n].trim()}\n`).join(""), names.join(";"), payloadHash].join("\n");
    const scope = `${day}/auto/s3/aws4_request`;
    const toSign = ["AWS4-HMAC-SHA256", amzDate, scope, sha(canon)].join("\n");
    const kSign = hmac(hmac(hmac(hmac("AWS4" + secret, day), "auto"), "s3"), "aws4_request");
    const sig = crypto.createHmac("sha256", kSign).update(toSign).digest("hex");
    const { host: _h, ...send } = h;
    send.authorization = `AWS4-HMAC-SHA256 Credential=${id}/${scope}, SignedHeaders=${names.join(";")}, Signature=${sig}`;
    return fetch(`https://${host}${path}${qs ? "?" + qs : ""}`, { method, headers: send, body, signal: AbortSignal.timeout(timeoutMs) });
  }

  return {
    // Returns a Buffer, or null when the object doesn't exist.
    async get(key, opts) {
      const r = await req("GET", key, opts);
      if (r.status === 404) return null;
      if (!r.ok) throw new Error(`R2 GET ${key}: ${r.status}`);
      return Buffer.from(await r.arrayBuffer());
    },
    async put(key, body, contentType = "application/octet-stream") {
      const b = Buffer.isBuffer(body) ? body : Buffer.from(body);
      // A PUT is idempotent: retry R2's occasional 5xx and network errors (one InternalError failed a 2-hour full sync).
      // About 90 s in all: on 2026-12-29 an outage outlasted the earlier 15 s and left DOB complaints half-written.
      for (let i = 0; ; i++) {
        let r, err;
        try { r = await req("PUT", key, { body: b, headers: { "content-type": contentType }, timeoutMs: 60000 }); } catch (e) { err = e; }
        if (r?.ok) return r.headers.get("etag");
        const msg = err ? String(err.message || err) : `${r.status} ${(await r.text()).slice(0, 200)}`;
        if (i >= 7 || (r && r.status < 500 && r.status !== 429)) throw new Error(`R2 PUT ${key}: ${msg}`);
        await new Promise((res) => setTimeout(res, Math.min(30000, 1000 * 2 ** i)));
      }
    },
    async del(key) {
      const r = await req("DELETE", key);
      if (!r.ok && r.status !== 404) throw new Error(`R2 DELETE ${key}: ${r.status}`);
    },
    // Every key under a prefix, with its ETag (an MD5 of the body for single-part uploads) and size.
    async list(prefix) {
      const out = [];
      let token;
      do {
        const query = { "list-type": "2", prefix, "max-keys": "1000", ...(token ? { "continuation-token": token } : {}) };
        const r = await req("GET", "", { query });
        if (!r.ok) throw new Error(`R2 LIST ${prefix}: ${r.status} ${(await r.text()).slice(0, 200)}`);
        const x = await r.text();
        for (const m of x.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
          const k = m[1].match(/<Key>(.*?)<\/Key>/)?.[1], e = m[1].match(/<ETag>(.*?)<\/ETag>/)?.[1], s = m[1].match(/<Size>(\d+)<\/Size>/)?.[1];
          out.push({ key: k.replace(/&amp;/g, "&"), etag: (e || "").replace(/&quot;|"/g, ""), size: +s });
        }
        token = /<IsTruncated>true<\/IsTruncated>/.test(x) ? x.match(/<NextContinuationToken>(.*?)<\/NextContinuationToken>/)?.[1] : null;
      } while (token);
      return out;
    },
  };
}
