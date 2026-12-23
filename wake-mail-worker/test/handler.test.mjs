import { test } from "node:test";
import assert from "node:assert/strict";
import { makeHandler } from "../src/handler.js";

class FakeEmailMessage { constructor(from, to, raw) { this.from=from; this.to=to; this.raw=raw; } }
const fetchHandler = makeHandler(FakeEmailMessage);
const env = {
  WAKE_SECRET: "test-secret-placeholder",
  WAKE_FROM: "wake@placeholder.example",
  WAKE_ALLOWED_TO: "rcpt@placeholder.example",
  SEND_EMAIL: { sent: [], async send(m) { this.sent.push(m); } },
};
function req(body, token = env.WAKE_SECRET) {
  return new Request("https://wake-mail.placeholder.example/wake", {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
}
test("unauthorized", async () => {
  const r = await fetchHandler(req({batch_id:"b1", to:"rcpt@placeholder.example"}, "wrong"), env);
  assert.equal(r.status, 401);
});
test("recipient not allowed", async () => {
  const r = await fetchHandler(req({batch_id:"b1", to:"evil@placeholder.example"}), env);
  assert.equal(r.status, 403);
});
test("body too large", async () => {
  const r = await fetchHandler(req("x".repeat(5000)), env);
  assert.equal(r.status, 413);
});
test("alert batch id accepted and sent", async () => {
  const r = await fetchHandler(req({batch_id:"alert-session_revoked", to:"rcpt@placeholder.example"}), env);
  assert.equal(r.status, 200);
  assert.equal(env.SEND_EMAIL.sent.length, 1);
});

test("send failure returns 502 with code", async () => {
  const badEnv = { ...env, SEND_EMAIL: { async send() {
    const e = new Error("nope"); e.code = "E_SEND"; throw e; } } };
  const r = await fetchHandler(
    req({batch_id:"b2", to:"rcpt@placeholder.example"}), badEnv);
  assert.equal(r.status, 502);
  const body = await r.json();
  assert.equal(body.error, "send_failed");
  assert.equal(body.code, "E_SEND");
});
