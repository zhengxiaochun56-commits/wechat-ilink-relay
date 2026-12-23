# 微信消息处理规范（防跑题/防失忆）

唤醒（邮件 batch_id 或 hook）后固定顺序，不要跳步：

1. `python3 queue.py list` 拉队列。只处理返回的 batches；
   队列为空 = 已被另一路（hook/邮件双触发）处理完，直接结束，不要编回复、不要重复发。
2. 先读上下文再回：队列里的 `context_recent`（旧→新）+ `python3 queue.py context 20`
   （本地 conversation.jsonl 双保险，list 自动记用户消息、reply 自动记助手回复）。
3. 只回答当前 batches 的话题。不要扯记忆里无关的待办/项目，不要重复已答内容。
   上下文对不上、指代不明时，先在微信里问一句确认，不要猜、不要跑题发挥。
4. `python3 queue.py reply '<回复>'` 回微信（中文、简洁）。
5. 回完逐个 `python3 queue.py ack <batch_id>` 排空，再 list 确认队列为空；
   若期间有新 batch 进来，回到第 2 步接着处理，不要漏。
