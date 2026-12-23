# 微信 iLink 中继 v2.3.0（全媒体版）

单容器 All-in-One：Python 3.11 + asyncio + aiohttp + cryptography。
长轮询收消息 → 媒体流式下载解密落盘 → SQLite 队列 → 独立 wake-mail Worker 唤醒邮件（只带 batch_id）→ 客户端拉队列处理 → 文字/图片/文件/视频经中继回微信 → ack 排空。

与 其他中继 严格物理隔离：不改 其他中继 现有 DO/路由，不触碰在跑的 其他账号。唤醒走独立 wake-mail Worker（见 `wake-mail-worker/`）。

## 新手部署（照抄版）

### 0. 前置条件
- 一个能扫码的微信账号（主人本人操作扫码，不要把 session 发给任何人，它等同密码）。
- 一台能跑 Docker 的机器或容器平台账号（本机、VPS、云容器均可）；需要一个持久化目录存数据（队列、媒体、session），重启不能丢。
- 本机装好：`git`、`docker`、`curl`、`python3`（客户端 queue.py 用，标准库即可）。验证：
  ```
  docker --version && curl --version | head -1 && python3 --version
  ```
  预期：三行版本号。缺哪个先装哪个（Docker 官网下 Docker Desktop / 按发行版包管理器装 docker.io）。
- 可选：Cloudflare 账号（部署 wake-mail 唤醒邮件 Worker 用；不用邮件唤醒时可跳过，改用客户端轮询 `/health` 的 queue_depth）。

### 1. 拿代码、生成密钥
```
git clone <仓库地址> wechat-ilink-relay
cd wechat-ilink-relay
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```
预期输出一行随机串，这就是 `RELAY_TOKEN`（中继 API 的 Bearer 密钥，自己生成、自己保管，不要提交进 git）。
再生成一个当 `WAKE_EMAIL_SECRET`（中继和 wake-mail Worker 共用同一值）：
```
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```

### 2. 变量从哪拿（对照 .env.example）
| 变量 | 来源 |
|---|---|
| `RELAY_TOKEN` | 上一步自己生成的随机串 |
| `DATA_DIR` | 容器内数据目录，默认 `/data`，不用改 |
| `PORT` | 容器监听端口，默认 8080；云平台给了 PORT 就用平台的 |
| `OWNER_SENDER_ID` | 主人微信 sender_id（扫码后首条消息进 pending 可查，见第 6 步）；不知道就先留空走确认流程 |
| `WAKE_EMAIL_TO` | 收唤醒邮件的邮箱（你自己的） |
| `WAKE_EMAIL_ENDPOINT` | wake-mail Worker 部署后的地址，形如 `https://wake-mail.<你的域名>/wake`（第 4 步拿到） |
| `WAKE_EMAIL_SECRET` | 第 1 步生成的第二个随机串 |
| 其余变量 | 都有默认值，新手不用填，见 `.env.example` 注释 |

### 3. 构建并启动中继
本机 Docker：
```
docker build -t wechat-ilink-relay .
docker run -d --name wechat-relay -p 8080:8080 \
  -v wechat-relay-data:/data \
  -e RELAY_TOKEN=<第1步的随机串> \
  wechat-ilink-relay
```
预期：输出一串容器 ID。验证：
```
curl -s http://127.0.0.1:8080/health
```
预期：`{"ok": true, "session_ok": false, "queue_depth": 0, ...}`。session_ok=false 是正常的，还没扫码（第 5 步）。
云容器平台：用本目录 Dockerfile 构建，挂持久卷到 `/data`，env 填 `RELAY_TOKEN`（及第 4 步的三个 WAKE_*），健康检查路径 `/health`，把平台给的域名记为 `https://<你的中继域名>`，下文命令里的 `http://127.0.0.1:8080` 换成它。

不用 Docker 直接跑（需 Python 3.11+）：
```
pip install -r requirements.txt
RELAY_TOKEN=<随机串> DATA_DIR=./data PORT=8080 python -m relay
```
预期：进程常驻无报错，另开终端 curl /health 同上。

### 4. 部署 wake-mail Worker（可选，邮件唤醒）
不用邮件唤醒可跳过本步（客户端自己轮询 queue_depth 即可）。
1. 装 wrangler 并登录：`npm i -g wrangler && wrangler login`（预期浏览器打开 Cloudflare 授权页，授权后终端显示成功）。
2. 编辑 `wake-mail-worker/wrangler.toml`：取消注释一种发信方式——Cloudflare Email Service 的 `[[send_email]]` binding（填 destination 为你的收件邮箱，需先在 Cloudflare 后台验证该收件地址，验证邮件点链接确认），或通用邮件 API 的 `MAIL_API_URL`；填 vars `WAKE_FROM`（发信地址，需是你域名下已配置发信的地址）、`WAKE_ALLOWED_TO`（允许收件列表，逗号分隔，填你的邮箱）。
3. 设密钥并部署：
   ```
   cd wake-mail-worker
   wrangler secret put WAKE_SECRET   # 粘贴第1步的 WAKE_EMAIL_SECRET
   wrangler deploy
   ```
   预期：输出 Worker 地址。给它绑独立子域名（如 `wake-mail.<你的域名>`）后，端点就是 `https://wake-mail.<你的域名>/wake`。
4. 回中继填 env 并重启：`WAKE_EMAIL_TO=<你的邮箱>`、`WAKE_EMAIL_ENDPOINT=https://wake-mail.<你的域名>/wake`、`WAKE_EMAIL_SECRET=<同上>`。
5. 验证（把占位换成你的值）：
   ```
   curl -s -X POST https://wake-mail.<你的域名>/wake \
     -H "Authorization: Bearer <WAKE_EMAIL_SECRET>" \
     -H "Content-Type: application/json" \
     -d '{"batch_id":"test-1","to":"<你的邮箱>"}'
   ```
   预期：200 且邮箱收到一封只有 batch_id 的邮件。401=密钥不对；500 not_configured=发信方式没配；502=发信失败（多为收件地址未在 Cloudflare 验证）。

### 5. 扫码拿 session 并导入
中继本身不生成二维码：session 来自微信 ClawBot / iLink 扫码登录工具（主人本人扫码，微信内「我 > 设置 > 插件 > 微信 ClawBot」完成启用/授权；出现验证码只在自己主动发起连接时输入）。扫码工具产出的 session JSON 形如 `{"bot_token": "<...>"}`（也接受 token/access_token 字段）。
导入（一次性，导入成功后接口自动关闭防覆盖）：
```
curl -s -X POST http://127.0.0.1:8080/session/import \
  -H "Authorization: Bearer <RELAY_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{"session": {"bot_token": "<扫码得到的 bot_token>"}}'
```
预期：200。400=session 格式不对（检查 JSON）；410=已有有效 session 不能覆盖（失效后会自动放行，或先 POST /session/reset，force 重置见接口表）。
再验：`curl -s http://127.0.0.1:8080/health` 预期 `session_ok: true`。

### 6. 绑定主人
1. 用主人微信给 ClawBot 发一条消息（如「你好」）。
2. 查待确认列表：
   ```
   curl -s http://127.0.0.1:8080/owner/pending -H "Authorization: Bearer <RELAY_TOKEN>"
   ```
   预期：pending 列表里有主人的 sender_id。
3. 确认：
   ```
   curl -s -X POST http://127.0.0.1:8080/owner/confirm \
     -H "Authorization: Bearer <RELAY_TOKEN>" -H "Content-Type: application/json" \
     -d '{"sender_id": "<上一步的 sender_id>"}'
   ```
   预期：200。之后只有主人消息入队+唤醒，其他人只进 pending。也可以把 sender_id 填进 env `OWNER_SENDER_ID` 预绑，重启生效。

### 7. queue 客户端验证收发
```
cd <仓库目录>
echo -n "<RELAY_TOKEN>" > .relay-token && chmod 600 .relay-token
export RELAY_BASE_URL=http://127.0.0.1:8080   # 云部署换成 https://<你的中继域名>
python3 queue.py list
```
预期：JSON，含 batches（主人刚发的消息）和 context_recent。
回一条并排空：
```
python3 queue.py reply "收到，测试成功"
python3 queue.py ack <list 里的 batch_id>
python3 queue.py list
```
预期：微信收到回复；第二次 list 的 batches 为空、health 的 queue_depth=0。全流程通。
发图片/文件：`python3 queue.py send-media image <图片路径>`（kind 可选 image/file/video/voice）。

### 8. 常见报错排查
| 现象 | 原因与处理 |
|---|---|
| curl /health 连接拒绝 | 容器没起来：`docker logs wechat-relay` 看报错；端口被占就换 `-p 18080:8080` |
| 401 unauthorized | Bearer 不对：检查 RELAY_TOKEN 与 .relay-token 是否同值、有无多余空格/换行 |
| session_ok=false | 没导入或已失效：重扫后按第 5 步重导入；有效 session 时导入返 410 是防覆盖，失效后自动放行 |
| 微信发消息队列没动静 | 没绑主人（第 6 步）或 session 失效；查 /owner/pending 和 /health |
| reply 返 token_expired | context_token 过期（约一天）：主人先发一条消息刷新，再重发 |
| reply 200 但微信没收到 | 出站被微信侧静默丢弃（账号级频控）：停发冷却几小时，恢复后只发短消息、避免连发长文 |
| 扫码提示暂时无法链接 | 扫码过频：停几小时再扫，期间不要反复重绑 |
| wake 邮件没到 | 查 Worker 部署与收件验证（第 4 步验证命令）；中继侧 wake 会自动退避重试，队列消息不丢，客户端轮询也能处理 |
| 413 / 507 | 媒体超上限（默认 50MB）/ 磁盘满：调 MAX_MEDIA_BYTES 或清数据卷（已 ack 媒体会自动清理） |
| 重启后 session/队列没了 | 数据目录没持久化：Docker 要挂 `-v` 卷、云平台要挂持久卷到 /data |

### 9. 每个文件是干什么的
| 文件 | 用途 |
|---|---|
| `relay/app.py` | 主服务：HTTP 接口、长轮询收消息、批次合并、唤醒、typing、清理循环 |
| `relay/ilink.py` | iLink 协议客户端：收发消息、媒体上传下载、session 校验与落盘 |
| `relay/db.py` | SQLite 存储：队列批次、媒体元数据、outbound 幂等状态、wake outbox、去重、主人绑定 |
| `relay/config.py` | 环境变量配置（全部占位，零硬编码密钥/地址） |
| `relay/crypto_util.py` | 媒体 AES-128-ECB + PKCS7 加解密 |
| `relay/security.py` | Bearer 鉴权、CDN 白名单、文件名消毒、MIME 嗅探 |
| `relay/__main__.py` | 启动入口：`python -m relay` |
| `queue.py` | 客户端 helper：拉队列/回复/ack/发媒体/typing + 本地 context_recent 日志 |
| `WECHAT-WORKER.md` | 客户端处理消息的规程（先读上下文、只答当前批次、防跑题） |
| `wake-mail-worker/` | 独立唤醒邮件 Worker（src/index.js 入口、src/mime.js 邮件组装、wrangler.toml 部署配置） |
| `tests/test_relay.py` | 离线测试（假 iLink，无网络无真账号） |
| `Dockerfile` / `requirements.txt` | 容器构建与 Python 依赖（aiohttp、cryptography） |
| `.env.example` / `.gitignore` | 环境变量模板（占位）/ 防密钥误提交清单 |
| `LICENSE` | MIT License |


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
| GET /reply-media/<key> | Bearer | 出站媒体状态（received/uploaded/sent/send_unknown） |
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

## 运行（部署时）

容器平台：挂持久卷 到 `/data`，用本目录 Dockerfile 构建，env 按上表配置，
健康检查 `/health`。扫码登录由主人本人操作，session 经 `/session/import` 导入（有效时一次性关闭）；登录态吊销/失效后 `/health` 的 session_ok=false，此时重扫并经同一接口重导入（或先 `POST /session/reset`）即可恢复。
主人绑定二选一：env `OWNER_SENDER_ID` 预绑，或首条消息进 pending_senders 后经
`POST /owner/confirm` 确认（绝不谁先发谁成主人）；确认前所有入站只进 pending 不入队不唤醒，
/reply 与 /reply-media 只许发给已确认主人（任意 sender_id 返 403）。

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


### 省 Token 优化
- 短消息合并窗口可调：`BATCH_MERGE_WINDOW_S`（默认 10，0=不合并），窗口内连发并入同一批次只唤醒一次。
- 无意义不唤醒：无文字/转写/媒体的消息（如空白、未知类型）只记去重，不入队、不唤醒、不回执；重复投递同样不重复唤醒。
- 长文本截断提示：批次 `text` 上限 `BATCH_TEXT_MAX_CHARS`（默认 8000，0=不限），超限截断并在文末标注「已截断：原文 N 字」，payload 带 `text_truncated`/`text_original_chars`；合并批次同样适用。
- queue 增量精简：`GET /queue?slim=1&since=<epoch>&limit=<N>` 只返精简字段（batch_id/created_at/sender_id/text/text_truncated/message_count/media_ids/media 精简元数据），`since` 只拉该时间后批次；`QUEUE_SLIM_DEFAULT=1` 可设为默认精简。`queue.py list [since_epoch]` 默认走 slim。
- 上下文截断/摘要上限可调（queue.py）：`CONTEXT_LOG_MAX`（日志留存条数，默认 200）、`CONTEXT_SHOW`（context_recent 返回条数，默认 10）、`CONTEXT_TEXT_CAP`（每条字数上限，默认 500，超限标注已截断）。
- 媒体去重不重复传：入站同一 CDN 对象（encrypt_query_param 相同）已落盘时直接复用，不重复下载解密；出站靠 Idempotency-Key 防重复发送（见媒体重试）。


## 架构

```
微信 ClawBot/iLink ──长轮询──> 中继容器（relay/，SQLite 队列+媒体落盘）
                                  │ 唤醒（只带 batch_id）
                                  v
                          wake-mail Worker ──邮件──> 客户端
                                  ^                    │ queue.py 拉队列
                                  └────── /reply 回微信 ┘
```
单实例部署（SQLite+长轮询，不支持多副本同账号）；数据全在 `DATA_DIR`（默认 /data）。

## 运维
- 监控：轮询 `/health`，重点看 `session_ok`、`last_poll_ok_at`（长时间不更新=轮询卡住）、`queue_depth`/`oldest_unacked_age_s`、`wake_dead_letter`、`disk_free_bytes`。`HEALTH_REQUIRE_AUTH=1` 可给 health 加鉴权。
- 报警：`session_revoked`/`disk_full`/`wake_dead_letter`/`backlog` 事件默认经 wake-mail 通道发 `alert-<event>` 唤醒邮件（`ALERT_VIA_WAKE_MAIL=0` 关），也可设 `ALERT_WEBHOOK_URL` POST JSON。
- 备份：停容器或用 SQLite 在线备份复制 `DATA_DIR` 整个目录（含 session，等同密码，加密保管）；恢复=挂回目录重启。
- 升级/回滚：拉新镜像/代码重启即可，DB 自动迁移；回滚换回旧镜像，数据目录不动。升级前先备份。
- 安全分级：设 `ADMIN_TOKEN` 后 session 导入/重置、主人确认只认 admin token，日常 `RELAY_TOKEN` 只能收发；鉴权失败限速 `AUTH_FAIL_LIMIT`/`AUTH_FAIL_WINDOW_S`（超限 429）。context_token/aes_key/session 明文在数据目录，卷请加密、权限收紧。
- 数据保留：`SEEN_RETAIN_DAYS`（30）/`ACKED_RETAIN_DAYS`（7）/`OUTBOUND_RETAIN_DAYS`（7）自动清理，0=不清理；媒体 ack 后 1 小时清理、密钥随删。
- 防漏回：`ACK_REQUIRE_REPLIED=1` 时 ack 必须带 `replied=true`，强制先回复后 ack。
- 文字幂等：`POST /reply` 支持 `Idempotency-Key`，同媒体口径（sent 重放不重发、token_expired 可重试、冲突 409）。
- queue.py 发图压缩依赖 ffmpeg（可选）：没有时降级发送原图并提示；context-log 明文存本地，注意保管。

## 接口错误码
| 码 | 含义 |
|---|---|
| 400 | 参数错（text/batch_id 缺失、session 格式、Idempotency-Key 非法、voice 非 SILK） |
| 401 | Bearer 不对 |
| 403 | 非主人 sender_id / wake 收件不在允许列表 |
| 404 | media/key 不存在 |
| 405 | wake-mail 非 POST |
| 409 | token_expired、duplicate_not_sent、idempotency_conflict、session 已有效不可覆盖、ack 未带 replied |
| 410 | session 有效时重复导入 |
| 413 | 请求体/媒体超上限 |
| 429 | 鉴权失败限速 |
| 500 | wake-mail 未配置发信 |
| 502 | send_unknown / wake 发信失败 |
| 507 | 磁盘满 |


## 客户端规程：上下文与自动换旁聊
- 上下文到约 60% 时主动开新旁聊：生成 ≤800 字交接摘要（重要事项/待办/最近对话，标注规则抽取、关键决定以长期记忆为准），带摘要切换并通知主人；无自动机制时由客户端在上下文变长/被压缩时主动提议、主人确认后切换。
- 短句/指代/数字选择先看共用日志最近 10 条接上文，完整消息不读省 token；重要事项（决定/拍板/部署/取消/待办/截止等及纯数字选项）自动标记，重要项目决定跨渠道同步。
- 回复前自检：草稿主谈另一渠道/项目而问题没提=串题改掉；数字选择复述选了哪项；答非所问重答；过长拆短。日志与聊天不放密钥真值，敏感内容整条记 [敏感内容已略]。


### 上下文防跑题（context_policy.py，0-token 规则）
- `plan_context(text)` 判定：短句/指代/纯数字选择 → 只读共用日志近 3 轮；完整自包含任务 → 不读旧上下文（省 token 防跑题）；显式换话题 → 清旧上下文。`queue.py list` 输出 `plan_context` 并按判定裁剪 `context_recent`。
- 回复前自检 `self_check(question, draft)`：数字选择须复述选了哪项、空稿拦截、过长拆短；串题（草稿主谈另一渠道/项目而问题没提）人工改掉。
- 共用日志重要标记 `mark_important`：决定/拍板/部署/取消/待办/截止等关键词或纯数字选项标 `important=true` 落日志。


## License

MIT License. See [LICENSE](LICENSE).
