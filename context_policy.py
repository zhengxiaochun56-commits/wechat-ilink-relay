"""Context anti-drift policy for the queue client (0-token, rule-based).

plan_context(text) decides how much shared-log context a reply needs:
- short / referential / numeric-choice messages: read last 3 rounds;
- complete self-contained tasks: read no old context (saves tokens,
  prevents drift);
- explicit topic switch: clear old context for this reply.
mark_important(text): shared-log important flag by keyword / numeric reply.
self_check(question, draft): reply pre-check for topic drift.
"""
from __future__ import annotations

import re

IMPORTANT_KEYWORDS = (
    "决定", "拍板", "选择", "部署", "取消", "不要", "记住", "待办",
    "截止", "交给", "先放着", "停止", "恢复", "以后", "全做", "优化",
)
TOPIC_SWITCH = ("换个话题", "换话题", "另外一个", "说别的", "新话题",
                "不说这个", "先不管这个")
REFERENTIAL = ("这个", "那个", "它", "上面", "刚才", "继续", "然后呢",
               "为什么", "怎么说", "什么意思")
_NUMERIC_RE = re.compile(r"^[0-9]+[a-zA-Z]?$|^[0-9]+[、,，][0-9]+$")


def mark_important(text: str) -> bool:
    text = (text or "").strip()
    if _NUMERIC_RE.match(text):
        return True
    return any(k in text for k in IMPORTANT_KEYWORDS)


def plan_context(text: str) -> dict:
    """Return {mode, read_rounds, clear_context, reason}."""
    text = (text or "").strip()
    if any(k in text for k in TOPIC_SWITCH):
        return {"mode": "topic_switch", "read_rounds": 0,
                "clear_context": True, "reason": "explicit topic switch"}
    if _NUMERIC_RE.match(text) or len(text) <= 12 or \
            (len(text) <= 20 and any(k in text for k in REFERENTIAL)):
        return {"mode": "short", "read_rounds": 3,
                "clear_context": False,
                "reason": "short/referential/numeric: last 3 rounds"}
    return {"mode": "complete", "read_rounds": 0,
            "clear_context": False,
            "reason": "complete task: no old context"}


def recent_rounds(entries: list, rounds: int) -> list:
    """Last N user+assistant rounds from shared-log entries (old->new)."""
    if rounds <= 0:
        return []
    return entries[-(rounds * 2):]


def self_check(question: str, draft: str) -> dict:
    """Reply pre-check: numeric choice restated, drift, overlong."""
    issues = []
    q = (question or "").strip()
    d = draft or ""
    if _NUMERIC_RE.match(q) and q not in d:
        issues.append("numeric choice not restated in draft")
    if not d.strip():
        issues.append("empty draft")
    if len(d) > 2000:
        issues.append("draft overlong: split into short messages")
    return {"ok": not issues, "issues": issues}
