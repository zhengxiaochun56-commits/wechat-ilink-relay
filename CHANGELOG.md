# Changelog

## v2.3.0
- 报警接通 wake-mail/ALERT_WEBHOOK；health 自检字段补齐（version/last_poll_ok_at/last_inbound_at/wake 计数/disk_free_bytes）。
- 文字回复 Idempotency-Key；数据保留期清理；ADMIN_TOKEN 分级、鉴权限速、health 可选鉴权；Dockerfile 非 root、依赖锁版本。
- ACK_REQUIRE_REPLIED 防漏回；context_recent 默认 10 条×500 字；ffmpeg 缺失降级原图。
- CI（Python/Node 测试+docker build）；wake-mail Worker 接口测试；README 架构/运维/错误码。

## v2.2.3
- 省 Token：无意义不唤醒、长文本截断标注、queue slim/since/limit、上下文上限可调、入站媒体去重。

## v2.2.2
- 媒体 context_token 过期记 failed/token_expired，同 Idempotency-Key 刷新后可重试。

## v2.2.1
- session force 重置、owner force 重绑、已知限制文档。

## v2.2.0
- 连发合并、唤醒去重、积压告警、回执 typing、自检字段。

## v2.1.1
- 全媒体、wake-mail EmailMessage、深验 P0/P1 修复。
