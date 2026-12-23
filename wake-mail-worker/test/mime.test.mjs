// Offline tests for the wake-mail Worker MIME builder.
// Run: node --test wake-mail-worker/test/mime.test.mjs
// (index.js itself imports cloudflare:email, only available in Workers;
// the pure MIME builder lives in src/mime.js so it can be tested here.)
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { buildRawMime } from "../src/mime.js";

test("buildRawMime produces minimal legal RFC 822 message", () => {
  const raw = buildRawMime({
    from: "wake@placeholder.example",
    to: "rcpt@placeholder.example",
    subject: "wechat-relay wake",
    text: "batch_id: abc-123\n",
  });
  const [head, body] = raw.split("\r\n\r\n");
  assert.match(head, /^From: wake@placeholder\.example$/m);
  assert.match(head, /^To: rcpt@placeholder\.example$/m);
  assert.match(head, /^Subject: wechat-relay wake$/m);
  assert.match(head, /^MIME-Version: 1\.0$/m);
  assert.match(head, /^Content-Type: text\/plain; charset="utf-8"$/m);
  assert.equal(body, "batch_id: abc-123\r\n");
  // No bare LF in headers.
  assert.ok(!/(?<!\r)\n/.test(head));
});

test("buildRawMime rejects header injection", () => {
  assert.throws(
    () =>
      buildRawMime({
        from: "a@placeholder.example\r\nBcc: evil@placeholder.example",
        to: "rcpt@placeholder.example",
        subject: "x",
        text: "y",
      }),
    /header injection/
  );
});

test("index.js uses EmailMessage, byte-length limit, no MailChannels", () => {
  const index = readFileSync(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /import \{ EmailMessage \} from "cloudflare:email";/);
  const src = readFileSync(new URL("../src/handler.js", import.meta.url), "utf8");
  assert.match(src, /new EmailMessage\(env\.WAKE_FROM, to, rawMime\)/);
  assert.match(src, /new TextEncoder\(\)\.encode\(raw\)\.byteLength > MAX_BODY/);
  assert.ok(!src.includes("api.mailchannels.net"), "MailChannels branch removed");
  assert.ok(!/SEND_EMAIL\.send\(\{/.test(src), "no plain-object send");
  // Generic mail API option stays configurable via var + secret.
  assert.match(src, /env\.MAIL_API_URL/);
  assert.match(src, /env\.MAIL_API_KEY/);
});

test("byte length differs from UTF-16 length for multibyte text", () => {
  const s = "微信".repeat(1500); // 3000 UTF-16 units, 9000 UTF-8 bytes
  assert.equal(s.length, 3000);
  assert.equal(new TextEncoder().encode(s).byteLength, 9000);
  assert.ok(new TextEncoder().encode(s).byteLength > 4096);
});
