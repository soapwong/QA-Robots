import tempfile
import unittest
from pathlib import Path

from bridge import alert_watcher


class TestAlertWatcher(unittest.TestCase):
    def test_normalize_and_fingerprint_dedup(self) -> None:
        t1, g1 = alert_watcher.normalize_error_template("NullPointerException at com.example.OrderService.pay(OrderService.java:42) orderId=123456")
        t2, g2 = alert_watcher.normalize_error_template("NullPointerException at com.example.OrderService.pay(OrderService.java:99) orderId=654321")
        self.assertFalse(g1 or g2)
        fp1 = alert_watcher.compute_fingerprint("w1", "order-svc", t1, package_prefix="com.example.")
        fp2 = alert_watcher.compute_fingerprint("w1", "order-svc", t2, package_prefix="com.example.")
        self.assertEqual(fp1, fp2)

    def test_run_watch_for_date_with_mocked_fetch_and_ask(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "config.json").write_text("{}", encoding="utf-8")
            watch = {
                "id": "w-order",
                "name": "订单告警",
                "group_id": "grp-alert",
                "app_name": "order-service",
                "repo": "order-service",
                "auto_investigate": True,
                "max_investigate_per_run": 5,
            }
            sample_msg = {
                "messageId": "m1",
                "conversationId": "grp-alert",
                "sender": "AlertBot",
                "createTime": "2026-12-15 10:00:00",
                "text": (
                    "# 业务异常告警\n"
                    "#### [环境]：prod\n"
                    "#### [应用名称]：order-service\n"
                    "#### [日志traceId]：trace-abc-123\n"
                    "#### [报错信息]：TimeoutException calling payment gateway ip=10.0.0.5\n"
                ),
            }

            def fake_fetch(group_id, target_date, *, profile=""):
                return {"messages": [sample_msg]}

            def fake_ask(prompt, *, sender="", task_id=""):
                return (
                    "【一句话根因】支付网关超时导致下单失败\n"
                    "【异常定位】PaymentClient\n"
                    "【影响评估】外部依赖瞬断\n"
                    "【排查证据】trace-abc-123",
                    root / "runtime" / "audit" / "a1.json",
                    {"audit_id": "a1", "elapsed_ms": 120, "is_error": False},
                )

            res = alert_watcher.run_watch_for_date(
                watch,
                "2026-12-15",
                bot_root=root,
                notify=False,
                fetch_fn=fake_fetch,
                ask_fn=fake_ask,
            )
            self.assertEqual(res["status"], "success")
            self.assertEqual(res["matched_messages"], 1)
            self.assertEqual(res["new_count"], 1)
            self.assertEqual(res["investigated_count"], 1)

            ledger = alert_watcher.load_ledger(root)
            item = next(iter(ledger["items"].values()))
            self.assertEqual(item["investigation"]["summary"], "支付网关超时导致下单失败")


if __name__ == "__main__":
    unittest.main()
