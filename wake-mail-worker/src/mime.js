// Minimal RFC 822 MIME builder for the Cloudflare send_email binding,
// which requires an EmailMessage(from, to, rawMime) — not a plain object.
// Pure module (no cloudflare: imports) so it is unit-testable offline.

function assertNoCrlf(name, value) {
  if (/[\r\n]/.test(String(value))) {
    throw new Error(`header injection in ${name}`);
  }
}

export function buildRawMime({ from, to, subject, text }) {
  assertNoCrlf("from", from);
  assertNoCrlf("to", to);
  assertNoCrlf("subject", subject);
  const headers = [
    `From: ${from}`,
    `To: ${to}`,
    `Subject: ${subject}`,
    "MIME-Version: 1.0",
    'Content-Type: text/plain; charset="utf-8"',
    "Content-Transfer-Encoding: 8bit",
  ];
  const body = String(text).replace(/\r?\n/g, "\r\n");
  return headers.join("\r\n") + "\r\n\r\n" + body;
}
