# wake-mail Worker（独立唤醒邮件通道）

与 其他中继 严格物理隔离：独立 Worker、独立 Secret，只发 batch_id 提示，不读队列、不碰任何 其他账号。

## 接口

`POST /wake`，`Authorization: Bearer <WAKE_SECRET>`，body `{"batch_id":"...","to":"..."}`。
限体 4KB（按 UTF-8 字节数）；`to` 必须在 `WAKE_ALLOWED_TO` 允许列表内；邮件正文只有 batch_id。

## 部署前要配（本轮不部署）

1. 二选一发信方式（零硬编码邮箱/密钥，全部走 binding/var/Secret）：
   - Cloudflare Email Service `send_email` binding（wrangler.toml 里取消注释并填 destination；代码用 `cloudflare:email` 的 `EmailMessage(from, to, rawMime)` 发最小合法 RFC 822 MIME，见 `src/mime.js`），或
   - 通用 HTTPS 邮件 API：var `MAIL_API_URL` + Secret `MAIL_API_KEY`，Worker 以 Bearer 鉴权 POST JSON `{from,to,subject,text}`。
   - MailChannels 免费直发已于 2024 下线，不再提供该分支；两种方式都没配时返 500 `not_configured`。
2. `wrangler secret put WAKE_SECRET`（与中继的 WAKE_EMAIL_SECRET 同值，独立于 其他中继 任何 secret）。
3. vars：`WAKE_FROM`（发信地址）、`WAKE_ALLOWED_TO`（允许收件列表，逗号分隔）。
4. 路由：给 Worker 绑一个独立子域名，地址填到中继的 `WAKE_EMAIL_ENDPOINT`（形如 `https://wake-mail.<domain>/wake`）。
5. 中继侧 env：`WAKE_EMAIL_TO`、`WAKE_EMAIL_ENDPOINT`、`WAKE_EMAIL_SECRET`。

## 502 send_failed 排查（实测经验）
- secret 校验过（非 401）但 502：发信环节失败，最常见是收件地址未在 Cloudflare Email Service 验证——去后台对 destination 地址发验证邮件并点链接（页面可能显示 Page not found，验证仍可能已生效，以复测 POST 返 200 为准）。
- 其次查：`WAKE_FROM` 是否为已配置发信的域名地址、`WAKE_ALLOWED_TO` 是否含收件人（不在列表返 403 不是 502）、send_email binding 是否绑对 Worker。
