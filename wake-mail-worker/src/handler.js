// Independent wake-mail Worker (physically isolated from 其他中继).
// POST /wake  Authorization: Bearer <WAKE_SECRET>  body: {"batch_id":"...","to":"..."}
// Sends one email containing only the batch_id hint.
//
// Mail sending, pick ONE at deploy time (no hardcoded address/secret):
//  (1) Cloudflare Email Service send_email binding (env.SEND_EMAIL):
//      must construct EmailMessage(from, to, rawMime) from
//      "cloudflare:email" — passing a plain object throws.
//  (2) A generic HTTPS mail API: set var MAIL_API_URL and secret
//      MAIL_API_KEY; this Worker POSTs JSON {from,to,subject,text}
//      with "Authorization: Bearer <MAIL_API_KEY>".
// (MailChannels free direct sending was shut down in 2024; not used.)
import { buildRawMime } from "./mime.js";

const MAX_BODY = 4096;

function timingSafeEqual(a, b) {
  const enc = new TextEncoder();
  const ba = enc.encode(a || "");
  const bb = enc.encode(b || "");
  if (ba.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ba.length; i++) diff |= ba[i] ^ bb[i];
  return diff === 0;
}

function json(status, obj) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

export function makeHandler(EmailMessage) {
  return async function fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== "/wake") return json(404, { error: "not_found" });
    if (request.method !== "POST") return json(405, { error: "method_not_allowed" });

    const auth = request.headers.get("Authorization") || "";
    const token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
    if (!env.WAKE_SECRET || !timingSafeEqual(token, env.WAKE_SECRET)) {
      return json(401, { error: "unauthorized" });
    }

    const raw = await request.text();
    // Limit by UTF-8 byte length, not UTF-16 code units (raw.length).
    if (new TextEncoder().encode(raw).byteLength > MAX_BODY) {
      return json(413, { error: "body_too_large" });
    }
    let body;
    try {
      body = JSON.parse(raw);
    } catch {
      return json(400, { error: "invalid_json" });
    }
    const batchId = String(body.batch_id || "");
    const to = String(body.to || "");
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(batchId)) {
      return json(400, { error: "bad_batch_id" });
    }
    const allowed = String(env.WAKE_ALLOWED_TO || "")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    if (!allowed.includes(to)) return json(403, { error: "recipient_not_allowed" });
    if (!env.WAKE_FROM) return json(500, { error: "not_configured" });

    const subject = "wechat-relay wake";
    const text = `batch_id: ${batchId}\n`;
    try {
      if (env.SEND_EMAIL && typeof env.SEND_EMAIL.send === "function") {
        const rawMime = buildRawMime({
          from: env.WAKE_FROM,
          to,
          subject,
          text,
        });
        await env.SEND_EMAIL.send(
          new EmailMessage(env.WAKE_FROM, to, rawMime)
        );
      } else if (env.MAIL_API_URL) {
        const headers = { "Content-Type": "application/json" };
        if (env.MAIL_API_KEY) {
          headers["Authorization"] = `Bearer ${env.MAIL_API_KEY}`;
        }
        const resp = await fetch(env.MAIL_API_URL, {
          method: "POST",
          headers,
          body: JSON.stringify({ from: env.WAKE_FROM, to, subject, text }),
        });
        if (!resp.ok) return json(502, { error: "send_failed", code: resp.status });
      } else {
        return json(500, { error: "not_configured" });
      }
    } catch (err) {
      return json(502, {
        error: "send_failed",
        code: String(err?.code || err?.name || "send_error"),
      });
    }
    return json(200, { ok: true });
  };
}
