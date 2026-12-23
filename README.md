# 微信 iLink 中继 v2.2.2（全媒体版）

单容器 All-in-One：Python 3.11 + asyncio + aiohttp + cryptography。
长轮询收消息 → 媒体流式下载解密落盘 → SQLite 队列 → 独立 wake-mail Worker 唤醒邮件（只带 batch_id）→ 客户端拉队列处理 → 文字/图片/文件/视频经中继回微信 → ack 排空。

与 其他中继 严格物理隔离：不改 其他中继 现有 DO/路由，不触碰在跑的 其他账号。唤醒走独立 wake-mail Worker（见 `wake-mail-worker/`）。

## 新手部署（照着做）

先看懂三块，缺一块都不通：

1. **中继本体**（本仓库根目录，Docker 容器）：长轮询收微信消息、存队列、回消息。必须挂持久卷 `/data`，否则重启丢 session 和队列。
2. **wake-mail Worker**（`wake-mail-worker/`，Cloudflare）：新消息时发一封只带 `batch_id` 的唤醒邮件，叫醒你的 agent。不配也能拉队列，但不会主动唤醒。
3. **客户端**（`queue.py` + 你的 agent）：收到唤醒后拉队列、回复、ack。处理规范见 `WECHAT-WORKER.md`。

> ⚠️ 本仓库**不含扫码登录工具**。你需要先用自己的 iLink 登录流程（主人本人扫码）拿到 session JSON，再导入中继（第 5 步）。session 等同密码：不要发给任何人、不要提交到 Git、不要贴进聊天/日志。频繁重扫可能触发微信侧限制，失效先冷却几小时再重扫，不要连扫。

### 第 0 步：准备

- 一个能跑 Docker 的平台（Railway / Fly.io / 自己的 VPS 等），带持久卷和公网 HTTPS 域名。
- 一个 Cloudflare 账号（部署 wake-mail Worker）+ 一个能发信的域名，或一个 HTTPS 邮件 API。
- 本地装好 `git`、`docker`（只用平台构建可免）、`curl`、Python 3.11+；部署 Worker 还要 Node.js + `wrangler`（`npm i -g wrangler`）。

### 第 1 步：生成两个密钥（自己生成，别用示例值）

```bash
openssl rand -hex 32   # 第一个 = RELAY_TOKEN（客户端访问中继用）
openssl rand -hex 32   # 第二个 = WAKE_EMAIL_SECRET / WAKE_SECRET（中继调 wake-mail 用，两边同值）
```

存进密码管理器。后面所有 `<...>` 都是要你替换的占位符。

### 第 2 步：部署 wake-mail Worker（先它，后中继）

```bash
cd wake-mail-worker
# 编辑 wrangler.toml：取消注释并填你的 WAKE_FROM、WAKE_ALLOWED_TO、
# send_email binding 的 destination_address（或改用 MAIL_API_URL），以及 routes 自定义域名
wrangler secret put WAKE_SECRET      # 粘贴第 1 步第二个密钥
wrangler deploy
```

- 收件地址必须先在 Cloudflare 邮箱服务里验证为 destination address，否则发信会被拒（`E_RECIPIENT_NOT_ALLOWED`）。
- 部署后记下地址，形如 `https://wake-mail.<你的域名>/wake`，下一步填。
- 细节和二选一发信方式见 `wake-mail-worker/README.md`。

### 第 3 步：部署中继本体

方式 A：容器平台（推荐）。把本仓库推到平台，用根目录 `Dockerfile` 构建；挂持久卷到 `/data`；绑定公网 HTTPS 域名；健康检查填 `/health`；环境变量按下表填（平台后台填，不要写进代码）：

| 变量 | 必填 | 填什么 |
|---|---|---|
| `RELAY_TOKEN` | ✅ | 第 1 步第一个密钥 |
| `DATA_DIR` | | `/data`（默认就是） |
| `PORT` | | 平台给的端口，默认 8080 |
| `WAKE_EMAIL_TO` | ✅* | 唤醒邮件收件地址（你的 agent 邮箱） |
| `WAKE_EMAIL_ENDPOINT` | ✅* | 第 2 步的 `https://wake-mail.<你的域名>/wake` |
| `WAKE_EMAIL_SECRET` | ✅* | 第 1 步第二个密钥（与 Worker 的 `WAKE_SECRET` 同值） |
| `OWNER_SENDER_ID` | | 已知主人 sender_id 时预绑；不知道就留空，走第 6 步确认 |

\* 不要唤醒邮件可不填，但这样只能靠定时拉队列。其他可选变量见下方「环境变量」和 `.env.example`，新手先全用默认。

方式 B：自己的机器 Docker：

```bash
git clone https://github.com/ouya520/wechat-ilink-relay.git
cd wechat-ilink-relay
docker build -t wechat-ilink-relay .
docker run -d --name wechat-relay --restart unless-stopped \
  -p 8080:8080 -v wechat-data:/data \
  -e RELAY_TOKEN='<第一个密钥>' \
  -e WAKE_EMAIL_TO='<agent邮箱>' \
  -e WAKE_EMAIL_ENDPOINT='https://wake-mail.<你的域名>/wake' \
  -e WAKE_EMAIL_SECRET='<第二个密钥>' \
  wechat-ilink-relay
```

自己机器还要在前面套 HTTPS 反向代理（Caddy/Nginx/Cloudflare Tunnel），不要把裸 HTTP 端口暴露公网——Bearer token 会明文过网。

### 第 4 步：验证中继活着

```bash
curl https://<你的中继域名>/health
# 期望：{"ok":true,"session_ok":false,"queue_depth":0,...}
# session_ok=false 正常，还没导入登录态（第 5 步）
curl -H "Authorization: Bearer <第一个密钥>" https://<你的中继域名>/queue
# 期望 200 和空队列；401 = token 不对；连不上 = 域名/端口/HTTPS 没配好
```

### 第 5 步：导入微信登录 session

用你自己的 iLink 登录流程扫码拿到 session JSON（至少含 `bot_token`/`token`/`access_token` 之一，可带 `bot_id`/`user_id`/`account_id`/`base_url`/`ilink_bot_id`），存成本地文件 `session.json`（别提交 Git），然后：

```bash
curl -X POST https://<你的中继域名>/session/import \
  -H "Authorization: Bearer <第一个密钥>" \
  -H "Content-Type: application/json" \
  --data @session.json
curl https://<你的中继域名>/health   # session_ok 应变 true
rm session.json                       # 导入成功后删本地副本，或移入密码管理器
```

- 有效 session 时导入口一次性关闭（返 410），防覆盖；失效（`session_ok=false`）后自动放行重导入；入站正常但出站被静默丢时，先 `POST /session/reset {"force":true}` 再重扫导入。
- 校验失败不落盘，可改好重试。

### 第 6 步：绑定主人（防陌生人冒充）

没预绑 `OWNER_SENDER_ID` 时：用主人微信给机器人发一条消息（这条只进 pending，不入队），然后：

```bash
curl -H "Authorization: Bearer <第一个密钥>" https://<你的中继域名>/owner/pending
# 看清待确认列表里哪个 sender_id 是主人本人，再确认（不要谁先发就确认谁）：
curl -X POST https://<你的中继域名>/owner/confirm \
  -H "Authorization: Bearer <第一个密钥>" -H "Content-Type: application/json" \
  -d '{"sender_id":"<主人sender_id>"}'
```

确认前入站不入队不唤醒，回复也只许发给已确认主人。

### 第 7 步：配客户端 queue.py

在 agent 运行的机器上：

```bash
export RELAY_BASE_URL=https://<你的中继域名>
printf '%s' '<第一个密钥>' > .relay-token && chmod 600 .relay-token   # 与 queue.py 同目录
python3 queue.py list        # 拉队列（空 = 没新消息）
python3 queue.py reply '你好' # 回一条文字到微信
python3 queue.py ack <batch_id>
```

子命令全表见下方「queue.py 客户端」。唤醒邮件到达后，agent 按 `WECHAT-WORKER.md` 的顺序处理：list → 读 context_recent → reply → ack → 再 list 确认排空。

### 第 8 步：端到端验收（全过才算部署完）

1. 主人微信发「测试」→ 收到唤醒邮件（只带 batch_id）→ `queue.py list` 能看到该批次。
2. `queue.py reply '收到'` → 微信里收到回复；`ack` 后 list 为空。
3. 发一张图片 → list 里有媒体元数据 → `queue.py media <media_id> ./x.jpg` 能下载。
4. `queue.py send-media image ./x.jpg` → 微信收到图片。
5. 重启容器 → `/health` 仍 `session_ok=true`（证明 /data 卷挂对了）。

### 常见问题

| 现象 | 先查 |
|---|---|
| `/health` 连不上 | 域名 DNS、HTTPS 证书、平台端口与 `PORT` 是否一致 |
| 401 | Bearer token 与 `RELAY_TOKEN` 不一致；queue.py 的 `.relay-token` 内容/权限 |
| `session_ok=false` | session 没导入或已失效：冷却后重扫重导入（第 5 步），不要连扫 |
| 发了消息没唤醒邮件 | Worker 的 `WAKE_ALLOWED_TO`、收件地址是否已在 Cloudflare 验证、`WAKE_EMAIL_SECRET` 两边是否同值；看中继日志 wake outbox 是否进 dead_letter |
| 微信发消息队列没动静 | 主人还没确认（第 6 步）；或 session 失效 |
| 回复 409 `token_expired` | context_token 过期，主人先发一条刷新再重发 |
| 接口 200 但微信没收到 | 可能被微信侧静默丢弃（频控）：停连发、冷却几小时、单条验证 |
| 507 / 媒体下载不了 | 卷满或超上限：查 `MEDIA_WATERMARK_BYTES`、卷容量（默认按 0.5GB 设计） |

### 代码地图（每个文件干什么）

| 路径 | 用途 |
|---|---|
| `relay/app.py` | HTTP 接口、队列、回复、typing、主人绑定、session 导入/重置、唤醒重试循环 |
| `relay/ilink.py` | iLink 长轮询、媒体下载解密、发送、session 校验与原子落盘 |
| `relay/db.py` | SQLite 队列/批次/wake_outbox/媒体记录 |
| `relay/config.py` | 全部环境变量（只读 env，零硬编码密钥/地址） |
| `relay/security.py` / `relay/crypto_util.py` | 鉴权与媒体加解密工具 |
| `queue.py` | 客户端 helper（list/reply/ack/media/send-media/typing/context） |
| `wake-mail-worker/` | 独立 Cloudflare Worker：只发带 batch_id 的唤醒邮件 |
| `tests/test_relay.py` / `wake-mail-worker/test/` | 离线测试（Python 56 + Node 4） |
| `.env.example` | 环境变量占位模板（真实值只填平台后台） |
| `WECHAT-WORKER.md` | agent 处理微信消息的固定顺序（防跑题/防重复回复） |


## 接口契约

| 接口 | 鉴权 | 说明 |
|---|---|---|
| GET /health | 无 | 最小状态（ok/session_ok/queue_depth/uptime），<200ms |
| GET /queue | Bearer | 未 ack 批次 + 媒体元数据（无 context_token/aes_key） |
| POST /queue/ack | Bearer | `{"batch_id":"..."}`，幂等，JSON 限体 256KB |
| POST /reply | Bearer | 文字，自动分段顺序发送，限体 256KB |
| POST /reply-media?kind=image\|file\|video\|voice&filename=... | Bearer | raw 流式上传，`Idempotency-Key` 防重，可选 `sender_id`；voice 须为腾讯 SILK 且带 `playtime_ms`（100..120000）；盘满 507、超限 413 |
| POST /typing | Bearer | `{"status":1}` 点亮「正在输入…」/ `{"status":2}` 取消；入站自动点亮、ack 排空自动取消 |
| GET /media/<id> | Bearer | 入站媒体原件，Range 续拉，nosniff + 消毒 Content-Disposition |
| GET /reply-media/<key> | Bearer | 出站媒体状态（received/uploaded/sent/failed/send_unknown） |
| POST /session/import | Bearer | 导入 session（校验通过才落盘，0600，原子写；校验失败不落盘可重试）。有效 session 时一次性关闭返 410 不可覆盖；session 吊销/失效（session_ok=false，落库持久化、重启不丢）后重新放行，可重导入恢复 |
| POST /session/reset | Bearer | session_ok=false 时可重置（返 import_open=true，随后可重导入）；有效 session 返 409，`{"force":true}` 可强制重置（入站正常但出站被静默丢时重扫用，2026-12-23 加；重置后旧 session 轮询成功不会顶回 session_ok） |
| GET /owner/pending | Bearer | 主人绑定状态 + 待确认发送者列表 |
| POST /owner/confirm | Bearer | `{"sender_id":"..."}` 确认待确认发送者为主人（已绑他人返 409） |

## 环境变量

见 `.env.example`，全部占位：`RELAY_TOKEN`、`DATA_DIR`（默认 /data）、`PORT`、
`MAX_MEDIA_BYTES`（默认 52428800）、`MAX_INBOUND_MEDIA_BYTES`（入站下载上限，默认同 MAX_MEDIA_BYTES）、
`OWNER_SENDER_ID`（预绑主人，空则走 /owner/confirm 确认流程）、`DISK_RESERVE_BYTES`、
`CHUNKED_UPLOAD_BUFFER_BYTES`（chunked 出站预检缓冲，0=用 MAX_MEDIA_BYTES）、`MEDIA_WATERMARK_BYTES`（默认 400MB）、
`WAKE_MAX_ATTEMPTS`（唤醒重试上限，默认 12，超限进 dead_letter 并告警）、
`WAKE_EMAIL_TO` / `WAKE_EMAIL_ENDPOINT` / `WAKE_EMAIL_SECRET`、`ILINK_BASE_URL`、
`BATCH_MERGE_WINDOW_S`（连发合并窗口，默认 10）、`WAKE_DEDUP_WINDOW_S`（同批次唤醒降频，默认 600）、
`BACKLOG_AGE_THRESHOLD_S`（未 ack 积压告警年龄，默认 600）、`BACKLOG_DEPTH_THRESHOLD`（默认 20）、
`BACKLOG_ALERT_COOLDOWN_S`（默认 600）、`RECEIPT_MODE`（typing/text/off，默认 typing）、
`RECEIPT_TEXT`（默认「收到」）、`RECEIPT_WINDOW_S`（回执窗口，默认 60）。
连发在合并窗口内并入同一未 ack batch（payload 含 messages/message_count，text 为合并文本），只唤醒一次；
/health 含 oldest_unacked_age_s，积压超阈值告警+重唤醒一次（冷却期内不重复）。
零密钥入库、零硬编码收件地址。

## 本地测试（离线）

```
python -m unittest discover -s tests -v
node --test wake-mail-worker/test/mime.test.mjs
```

## 已知限制

- 出站语音条：接口已支持（media_type=4、voice_item encode_type=6=SILK/24kHz/playtime），但 iLink 通道实测静默丢弃（2026-12-23 两次 sent 未送达，参考实现亦标注禁用）；音频实际走 file，voice 仅保留待通道变化时复测。
- 主动推送依赖 context_token（约一天过期），过期返回 `token_expired`，需主人先发一条。
- session 存部署平台，等同密码；登录态吊销/过期后需重扫并重导入（session_ok=false 时导入口自动放行，有效时不可覆盖，force 重置除外）。
- Volume 0.5GB 硬顶：出站单文件默认 50MB、单份临时文件流式加密直传；盘满入站只存元数据并标注「中继盘满未下载」，出站返 507。
- 出站可能被微信侧静默丢弃（接口 200 但未送达），疑似账号级频控/限制；出现时停止连发测试、冷却后再单条验证，避免长篇/连发。

## 行为细节

### context_token 过期与媒体重试
- 主动发送依赖入站带来的 context_token（约一天过期，入站时自动刷新落库）。
- 文字发送过期：`POST /reply` 返 409 `{"error":"token_expired","sent_segments":N}`，已发段数如实报，不假成功；主人再发一条刷新 token 后重发未发部分。
- 媒体发送过期：明确记 `status=failed, error=token_expired`（不是 send_unknown），响应带 `retryable=true`；token 刷新后用**同一 Idempotency-Key + 同一内容**重试可成功。内容不同返 409 `idempotency_conflict`；已 sent 的重放只报 `duplicate=true` 不重发；`send_unknown`（结果不明）重放返 409 `duplicate_not_sent`，不误拦也不假成功。状态可经 `GET /reply-media/<key>` 查询。

### 自检字段（GET /health，无鉴权）
`ok`、`session_ok`（登录态是否有效）、`queue_depth`（未 ack 批次数）、`oldest_unacked_age_s`（最旧未 ack 年龄秒）、`typing_active`（输入指示是否在亮）、`uptime_s`/`uptime`。积压自检：`oldest_unacked_age_s` 超 `BACKLOG_AGE_THRESHOLD_S`（默认 600）或 `queue_depth` 超 `BACKLOG_DEPTH_THRESHOLD`（默认 20）时告警并重唤醒一次，`BACKLOG_ALERT_COOLDOWN_S`（默认 600）内不重复；告警邮件只带 batch_id。

### wake outbox 重试退避
- 唤醒先落库（与批次同事务入 wake_outbox），再异步发送；失败/崩溃/重启后由重试循环补发，不丢唤醒。
- 退避：`min(300, WAKE_RETRY_BASE_S × 2^attempts)` 秒（基数默认 5s，代码内配置），重试扫描间隔默认 30s；尝试达 `WAKE_MAX_ATTEMPTS`（默认 12）进 `dead_letter` 并告警，不再重试。
- 同批次唤醒去重：`WAKE_DEDUP_WINDOW_S`（默认 600）内最多唤醒一次；已 sent/dead_letter 的批次不重唤醒。唤醒邮件只带 batch_id，不带消息内容。

### typing 细节
- 入站即回执：`RECEIPT_MODE=typing`（默认）点亮「正在输入…」，`text` 发短回执（`RECEIPT_TEXT`，默认「收到」），`off` 关闭；同一发送者 `RECEIPT_WINDOW_S`（默认 60）内最多一次。回执失败不阻塞处理。
- typing 循环每 8 秒续亮，最长 600 秒；ticket 缓存 540 秒，失效自动刷新重试一次。队列 ack 排空自动取消（status=2）；也可 `POST /typing {"status":1|2}` 手动控制。typing 是 best-effort，失败只记日志。

### 去重
- 入站：平台 msg_id 优先作去重键（`id:<sender>:<msg_id>`），无 id 时用发送者+时间戳+内容规范化 JSON 的 sha256；重复投递不重复入队、不重复唤醒。长轮询游标只在整批处理成功后推进，崩溃重投靠去重兜底。
- 连发合并：`BATCH_MERGE_WINDOW_S`（默认 10）内的连发并入同一未 ack 批次（payload 含 `messages`/`message_count`，`text` 为合并文本），只唤醒一次。
- 出站：`Idempotency-Key` 防重，见上「媒体重试」。

### 媒体清理与上限
- 入站媒体流式下载解密落盘，单文件上限 `MAX_INBOUND_MEDIA_BYTES`（默认同 `MAX_MEDIA_BYTES`，50MB）；超限只记元数据不落盘。
- 磁盘水位：媒体总量达 `MEDIA_WATERMARK_BYTES`（默认 400MB）或剩余空间低于 `DISK_RESERVE_BYTES`（默认 64MB）时只记元数据；出站上传盘满返 507。
- 清理循环每 600 秒（代码内配置）删除已 ack 且保留期满（默认 ack 后 3600 秒）的媒体文件与记录；未 ack 媒体永不清理。关停时清半成品临时文件。

### 语音与转写
- 入站语音：平台 voice_item 自带转写文本（text/transcript 字段）时并入批次 `text`，语音文件本身仍按媒体落盘可拉取；无转写时只有媒体引用，需客户端自行转写。
- 出站语音条：接口支持（kind=voice，须腾讯 SILK、带 playtime_ms 100..120000），但 iLink 通道实测静默丢弃，音频实际走 file，voice 仅保留待通道变化时复测。

### CDN 白名单（SSRF 防护）
- 入站媒体下载只允许 https 且主机在白名单内：默认 `novac2c.cdn.weixin.qq.com`，`CDN_EXTRA_HOSTS`（逗号分隔）可加；重定向逐跳校验，任一跳不在白名单即拒绝。
- 媒体下载流式解密（AES-128-ECB + PKCS7），边下边解密落盘，不整文件进内存。

### queue.py 客户端与 context_recent
- `queue.py` 是客户端 helper：`RELAY_BASE_URL` 环境变量指向中继域名，token 读同目录 `.relay-token`（0600，不打印、不入库）。
- 子命令：`list`（拉队列）、`ack <batch_id>`、`reply '<文本>'`、`media <media_id> <path>`、`send-media <kind> <path> [caption]`、`typing [stop]`、`context [N]`。
- 本地对话日志 `context-log.jsonl`（0600，留最近 200 条）：`list` 记录新用户批次（按 batch_id 去重），`reply`/`send-media` 成功后记录助手侧；`list` 返回 `context_recent`（旧→新，不含当前 batches，每条文本截断 2000 字）。处理新批次前先读 `context_recent` 接上文，只答当前批次话题；队列为空说明已被另一路处理完，不要重复回复。


## License

MIT License. See [LICENSE](LICENSE).
