import datetime as dt
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from bridge import alert_watcher


class TestAlertWatcher(unittest.TestCase):
    def test_normalize_and_fingerprint_dedup(self) -> None:
        t1, g1 = alert_watcher.normalize_error_template(
            "NullPointerException at com.example.OrderService.pay(OrderService.java:42) orderId=123456"
        )
        t2, g2 = alert_watcher.normalize_error_template(
            "NullPointerException at com.example.OrderService.pay(OrderService.java:99) orderId=654321"
        )
        self.assertFalse(g1 or g2)
        fp1 = alert_watcher.compute_fingerprint("w1", "order-svc", t1, package_prefix="com.example.")
        fp2 = alert_watcher.compute_fingerprint("w1", "order-svc", t2, package_prefix="com.example.")
        self.assertEqual(fp1, fp2)

    def test_ledger_lock_fallback_when_fcntl_is_none(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with mock.patch.object(alert_watcher, "fcntl", None):
                with alert_watcher.ledger_lock(root):
                    self.assertTrue((root / "runtime" / "alert-ledger.lock").exists())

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

            digest_path = root / "bot-workspace" / "kb" / "_auto" / "active-alerts.md"
            self.assertTrue(digest_path.is_file())
            digest_text = digest_path.read_text(encoding="utf-8")
            self.assertIn("order-service", digest_text)
            self.assertIn("支付网关超时导致下单失败", digest_text)
            self.assertIn("trace-abc-123", digest_text)

    def test_sync_sanitized_alerts_digest_masks_pii_secrets_and_never_emits_webhooks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            webhook_tok = "wh_tok_secret_99887766"
            webhook_sec = "SEC" + "ab12cd34ef567890123456"
            alert_watcher.save_webhooks(
                {
                    "ops": {
                        "webhook_url": f"https://oapi.dingtalk.com/robot/send?access_token={webhook_tok}",
                        "secret": webhook_sec,
                    }
                },
                bot_root=root,
            )

            today = dt.date.today()
            recent_date = (today - dt.timedelta(days=2)).isoformat()
            expired_date = (today - dt.timedelta(days=30)).isoformat()

            fake_sk = "sk-" + "z" * 24
            fake_phone = "136" + "87654321"
            fake_id_card = "110101" + "19900307" + "887X"

            ledger = alert_watcher._empty_ledger()
            ledger["items"] = {
                "alrt_active": {
                    "id": "alrt_active",
                    "app_name": "pay-service",
                    "status": "analyzed",
                    "last_seen_date": recent_date,
                    "last_seen_at": f"{recent_date} 12:00:00",
                    "total_hits": 7,
                    "error_template": f"PayException mobile={fake_phone} idCard={fake_id_card}",
                    "latest_trace_id": "tr-pay-001",
                    "sample_trace_ids": ["tr-pay-001", "tr-pay-002"],
                    "investigation": {
                        "status": "done",
                        "summary": f"渠道返回鉴权失败 key={fake_sk} user=ops_admin@example.com",
                    },
                    "note": f"值班人 {fake_phone} 已确认属于测试商户",
                },
                "alrt_old_resolved": {
                    "id": "alrt_old_resolved",
                    "app_name": "legacy-service",
                    "status": "resolved",
                    "last_seen_date": expired_date,
                    "last_seen_at": f"{expired_date} 09:00:00",
                    "total_hits": 1,
                    "error_template": "OldResolvedException",
                    "latest_trace_id": "tr-old-999",
                    "sample_trace_ids": ["tr-old-999"],
                    "investigation": {"summary": "一个月前已修复"},
                    "note": "",
                },
            }

            alert_watcher.save_ledger(ledger, bot_root=root)
            digest_path = root / "bot-workspace" / "kb" / "_auto" / "active-alerts.md"
            self.assertTrue(digest_path.is_file())
            content = digest_path.read_text(encoding="utf-8")

            self.assertIn("alrt_active", content)
            self.assertIn("pay-service", content)
            self.assertIn("`analyzed`", content)
            self.assertIn("tr-pay-001", content)
            self.assertIn("<PHONE>", content)
            self.assertIn("<ID_CARD>", content)
            self.assertIn("<EMAIL>", content)
            self.assertIn("[REDACTED_SECRET]", content)

            self.assertNotIn(fake_sk, content)
            self.assertNotIn(fake_phone, content)
            self.assertNotIn(fake_id_card, content)
            self.assertNotIn("ops_admin@example.com", content)
            self.assertNotIn(webhook_tok, content)
            self.assertNotIn(webhook_sec, content)
            self.assertNotIn("alrt_old_resolved", content)

    def test_cli_sync_digest_subcommand(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ledger = alert_watcher._empty_ledger()
            ledger["items"] = {
                "alrt_cli": {
                    "id": "alrt_cli",
                    "app_name": "user-service",
                    "status": "open",
                    "last_seen_date": dt.date.today().isoformat(),
                    "error_template": "UserNotFoundException",
                    "latest_trace_id": "tr-cli-1",
                    "sample_trace_ids": ["tr-cli-1"],
                    "investigation": {"summary": "待核查"},
                    "note": "观察中",
                }
            }
            alert_watcher._atomic_write_json(root / "runtime" / "alert-ledger.json", ledger)

            buf = io.StringIO()
            with mock.patch.dict(os.environ, {"QABOT_ROOT": str(root)}):
                with redirect_stdout(buf):
                    rc = alert_watcher.main(["sync-digest"])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue().strip())
            self.assertIs(payload["ok"], True)
            out_path = Path(payload["path"])
            self.assertTrue(out_path.is_file())
            self.assertIn("alrt_cli", out_path.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
