// Independent wake-mail Worker entry (Cloudflare).
import { EmailMessage } from "cloudflare:email";
import { makeHandler } from "./handler.js";

export default { fetch: makeHandler(EmailMessage) };
