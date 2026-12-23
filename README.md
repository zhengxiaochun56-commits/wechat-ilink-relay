# 微信 iLink 中继 v2.2.2（全媒体版）

单容器 All-in-One：Python 3.11 + asyncio + aiohttp + cryptography。
长轮询收消息 → 媒体流式下载解密落盘 → SQLite 队列 → 独立 wake-mail Worker 唤醒邮件（只带 batch_id）→ 客户端拉队列处理 → 文字/图片/文件/视频经中继回微信 → ack 排空。

与 其他中继 严格物理隔离：不改 其他中继 现有 DO/路由，不触碰在跑的 其他账号。唤醒走独立 wake-mail Worker（见 `wake-mail-worker/`）。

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

## License

MIT License. See [LICENSE](LICENSE).
