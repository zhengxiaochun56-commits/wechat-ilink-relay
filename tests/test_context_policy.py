"""Context anti-drift policy tests (offline, rule-based)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from context_policy import (mark_important, plan_context, recent_rounds,
                            self_check)


class ContextPolicyTestCase(unittest.TestCase):
    def test_short_reads_three_rounds(self):
        for text in ("继续", "这个呢", "1", "1a", "为什么"):
            plan = plan_context(text)
            self.assertEqual(plan["mode"], "short", text)
            self.assertEqual(plan["read_rounds"], 3)

    def test_complete_task_no_old_context(self):
        plan = plan_context("帮我把这个仓库的部署文档完整重写一遍并跑全部测试")
        self.assertEqual(plan["mode"], "complete")
        self.assertEqual(plan["read_rounds"], 0)

    def test_topic_switch_clears(self):
        plan = plan_context("换个话题，说说晚饭吃什么好")
        self.assertEqual(plan["mode"], "topic_switch")
        self.assertTrue(plan["clear_context"])

    def test_important_marking(self):
        self.assertTrue(mark_important("决定部署"))
        self.assertTrue(mark_important("1234"))
        self.assertTrue(mark_important("先放着"))
        self.assertFalse(mark_important("今天天气不错"))

    def test_recent_rounds_and_self_check(self):
        entries = [{"role": "user", "text": str(i)} for i in range(10)]
        self.assertEqual(len(recent_rounds(entries, 3)), 6)
        self.assertEqual(recent_rounds(entries, 0), [])
        self.assertFalse(self_check("1", "好的")["ok"])
        self.assertTrue(self_check("1", "选 1，已执行")["ok"])


if __name__ == "__main__":
    unittest.main()
