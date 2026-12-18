import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from bridge import kb_curator


class TestKbCurator(unittest.TestCase):
    def test_sanitize_runbook_text_masks_secrets_pii_and_preserves_limit(self) -> None:
        fake_sk = "sk-" + "m" * 24
        fake_phone = "135" + "24681357"
        fake_id_card = "310101" + "19920518" + "432X"
        raw = (
            f"token={fake_sk} phone={fake_phone} id={fake_id_card} "
            "mail=dev.user@corp.example.com "
            "trace=550e8400-e29b-41d4-a716-446655440000 "
            "SQL: SELECT id FROM t_order WHERE buyer_id = 987654321 AND order_no = '202612170001' LIMIT 100000"
        )
        cleaned = kb_curator.sanitize_runbook_text(raw)
        self.assertIn("[REDACTED_SECRET]", cleaned)
        self.assertIn("<PHONE>", cleaned)
        self.assertIn("<ID_CARD>", cleaned)
        self.assertIn("<EMAIL>", cleaned)
        self.assertIn("<UUID>", cleaned)
        self.assertIn("buyer_id = <ID>", cleaned)
        self.assertIn("order_no = '<ID>'", cleaned)
        self.assertIn("LIMIT 100000", cleaned)

        self.assertNotIn(fake_sk, cleaned)
        self.assertNotIn(fake_phone, cleaned)
        self.assertNotIn(fake_id_card, cleaned)
        self.assertNotIn("dev.user@corp.example.com", cleaned)
        self.assertNotIn("550e8400-e29b-41d4-a716-446655440000", cleaned)
        self.assertNotIn("987654321", cleaned)

    def test_compute_workspace_prompt_fingerprint_invalidation_and_mtime_cache(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "bot-workspace"
            (ws / "skills" / "s1").mkdir(parents=True)
            (ws / "kb" / "runbooks").mkdir(parents=True)
            (ws / "kb" / "_auto").mkdir(parents=True)
            ext_kb = root / "external-kb"
            ext_kb.mkdir(parents=True)
            dom_dir = root / "domain-pack"
            dom_dir.mkdir(parents=True)

            claude_md = ws / "CLAUDE.md"
            self.assertEqual(kb_curator.compute_workspace_prompt_fingerprint(claude_md, workspace_dir=ws), "")

            claude_md.write_text("# System Rules v1", encoding="utf-8")
            skill_md = ws / "skills" / "s1" / "SKILL.md"
            skill_md.write_text("skill v1", encoding="utf-8")
            rb_md = ws / "kb" / "runbooks" / "rb1.md"
            rb_md.write_text("runbook v1", encoding="utf-8")
            alerts_md = ws / "kb" / "_auto" / "active-alerts.md"
            alerts_md.write_text(
                "## [alrt_1] order-svc (`open`)\n- **最近出现日期**: `2026-12-15`（累计命中 3 次）\n- **值班备注**: 无\n",
                encoding="utf-8",
            )
            ext_doc = ext_kb / "faq.md"
            ext_doc.write_text("external faq v1", encoding="utf-8")
            dom_json = dom_dir / "domain.json"
            dom_json.write_text('{"scope_description": "订单域 v1"}', encoding="utf-8")

            cfg = {"kb_source": str(ext_kb), "domain_dir": str(dom_dir)}
            fp1 = kb_curator.compute_workspace_prompt_fingerprint(
                claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
            )
            self.assertEqual(len(fp1), 12)

            # Second call on unchanged tree must hit in-memory (mtime_ns, size) cache without re-reading disk
            with mock.patch.object(Path, "read_bytes", side_effect=AssertionError("unexpected disk read")) as spy_read:
                fp_cached = kb_curator.compute_workspace_prompt_fingerprint(
                    claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
                )
                self.assertEqual(fp_cached, fp1)
                spy_read.assert_not_called()

            # Volatile hit count bump in kb/_auto/active-alerts.md must NOT invalidate fingerprint
            alerts_md.write_text(
                "## [alrt_1] order-svc (`open`)\n- **最近出现日期**: `2026-12-15`（累计命中 128 次）\n- **值班备注**: 无\n",
                encoding="utf-8",
            )
            fp_same_alert = kb_curator.compute_workspace_prompt_fingerprint(
                claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
            )
            self.assertEqual(fp_same_alert, fp1)

            # Status or on-call note change in kb/_auto/active-alerts.md MUST update fingerprint
            alerts_md.write_text(
                "## [alrt_1] order-svc (`ignored`)\n- **最近出现日期**: `2026-12-15`（累计命中 128 次）\n- **值班备注**: 已知上游重试噪音\n",
                encoding="utf-8",
            )
            fp_alert_updated = kb_curator.compute_workspace_prompt_fingerprint(
                claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
            )
            self.assertNotEqual(fp_alert_updated, fp1)

            # Editing kb/runbooks/*.md invalidates fingerprint
            rb_md.write_text("runbook v2 updated content", encoding="utf-8")
            fp_rb_updated = kb_curator.compute_workspace_prompt_fingerprint(
                claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
            )
            self.assertNotEqual(fp_rb_updated, fp_alert_updated)

            # Editing external kb_source invalidates fingerprint
            ext_doc.write_text("external faq v2 updated", encoding="utf-8")
            fp_ext_updated = kb_curator.compute_workspace_prompt_fingerprint(
                claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
            )
            self.assertNotEqual(fp_ext_updated, fp_rb_updated)

            # Editing domain.json invalidates fingerprint
            dom_json.write_text('{"scope_description": "订单与支付域 v2"}', encoding="utf-8")
            fp_dom_updated = kb_curator.compute_workspace_prompt_fingerprint(
                claude_md, workspace_dir=ws, cfg=cfg, bot_root=root
            )
            self.assertNotEqual(fp_dom_updated, fp_ext_updated)

    def test_distill_runbook_with_human_correction_and_sql_log_filtering(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "bot-workspace" / "repos" / "order-service" / "src").mkdir(parents=True)
            (root / "bot-workspace" / "repos" / "order-service" / "src" / "OrderSettleService.java").write_text(
                "class OrderSettleService {}", encoding="utf-8"
            )
            audit_dir = root / "runtime" / "audit"
            audit_dir.mkdir(parents=True)
            logs_dir = root / "runtime" / "logs"
            logs_dir.mkdir(parents=True)

            fake_phone = "139" + "00139000"
            audit_record = {
                "audit_id": "20261217-120000-abcd1234",
                "task_id": "task-order-01",
                "question": f"用户 {fake_phone} 的订单 88990011 为什么一直显示待结算？",
                "result": "初步怀疑是定时任务宕机导致未结算。",
            }
            (audit_dir / "20261217-120000-abcd1234.json").write_text(
                json.dumps(audit_record, ensure_ascii=False), encoding="utf-8"
            )

            sql_entries = [
                {
                    "time": "2026-12-17T12:00:02",
                    "task_id": "task-order-01",
                    "env": "prod",
                    "schema": "order_db",
                    "sql": "SELECT * FROM t_settle_flow",
                    "status": "rejected",
                    "reason": "EXPLAIN full table scan rejected",
                },
                {
                    "time": "2026-12-17T12:00:05",
                    "task_id": "task-order-01",
                    "env": "prod",
                    "schema": "order_db",
                    "sql": "SELECT order_no, settle_status FROM t_order WHERE order_no = '88990011' LIMIT 200",
                    "status": "ok",
                },
                {
                    "time": "2026-12-17T12:00:06",
                    "task_id": "task-unrelated",
                    "env": "prod",
                    "schema": "user_db",
                    "sql": "SELECT id FROM t_other_table WHERE id = 1 LIMIT 10",
                    "status": "ok",
                },
            ]
            (logs_dir / "sql-20261217.jsonl").write_text(
                "\n".join(json.dumps(e, ensure_ascii=False) for e in sql_entries) + "\n",
                encoding="utf-8",
            )

            human_reply = (
                "人工纠偏：并非定时任务宕机，而是跨境渠道 T+1 结算冻结期未满。"
                "核查源码 repos/order-service/src/OrderSettleService.java 与 t_order.settle_status=2 即可确认。"
            )

            # 1) Deterministic distillation (llm_runner=None)
            distilled = kb_curator.distill_runbook_from_records(
                bot_root=root,
                audit_id="20261217-120000-abcd1234",
                final_reply=human_reply,
                llm_runner=None,
            )
            self.assertRegex(distilled["slug"], r"^[a-z0-9][a-z0-9_-]{1,62}$")
            self.assertIn("order-service", distilled["repos"])
            self.assertIn("order-service/src/OrderSettleService.java", distilled["referenced_paths"])
            self.assertEqual(distilled["source_audit_id"], "20261217-120000-abcd1234")

            md = distilled["markdown"]
            self.assertIn("## 症状与触发条件", md)
            self.assertIn("## 标准只读核查路径", md)
            self.assertIn("## 业务口径与纠偏结论", md)
            self.assertIn("T+1 结算冻结期未满", md)
            self.assertIn("SELECT order_no, settle_status FROM t_order WHERE order_no = '<ID>' LIMIT 200", md)
            self.assertNotIn("t_settle_flow", md)
            self.assertNotIn("t_other_table", md)
            self.assertNotIn("88990011", md)
            self.assertNotIn(fake_phone, md)

            # 2) Custom llm_runner receives already-sanitized prompt and parses structured JSON
            captured_prompts: list[str] = []

            def fake_llm(prompt: str) -> str:
                captured_prompts.append(prompt)
                return json.dumps(
                    {
                        "slug": "order-settle-t1-freeze",
                        "title": "订单 T+1 跨境结算冻结排查",
                        "cues": ["待结算", "settle_status"],
                        "repos": ["order-service"],
                        "referenced_paths": ["order-service/src/OrderSettleService.java"],
                        "markdown": (
                            "## 症状与触发条件\n订单 88990011 显示待结算\n\n"
                            "## 标准只读核查路径\n查 t_order 表\n\n"
                            "## 业务口径与纠偏结论\n属于 T+1 冻结期正常状态"
                        ),
                    },
                    ensure_ascii=False,
                )

            llm_res = kb_curator.distill_runbook_from_records(
                bot_root=root,
                audit_id="20261217-120000-abcd1234",
                final_reply=human_reply,
                llm_runner=fake_llm,
            )
            self.assertEqual(len(captured_prompts), 1)
            self.assertNotIn("88990011", captured_prompts[0])
            self.assertNotIn(fake_phone, captured_prompts[0])
            self.assertIn("人工纠偏后最终权威回复", captured_prompts[0])
            self.assertEqual(llm_res["slug"], "order-settle-t1-freeze")
            self.assertNotIn("88990011", llm_res["markdown"])

            # 3) Unsafe audit_id traversal rejected
            with self.assertRaises(ValueError):
                kb_curator.distill_runbook_from_records(bot_root=root, audit_id="../escape")

    def test_distill_runbook_from_alert_ledger_and_llm_failure_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ledger_dir = root / "runtime"
            ledger_dir.mkdir(parents=True)
            (ledger_dir / "alert-ledger.json").write_text(
                json.dumps(
                    {
                        "version": 1,
                        "items": {
                            "alrt_9988": {
                                "id": "alrt_9988",
                                "app_name": "billing-service",
                                "repo": "billing-service",
                                "error_template": "RpcTimeoutException user=12345678",
                                "note": "下游账单中心夜间批处理抖动",
                                "investigation": {
                                    "status": "done",
                                    "summary": "账单批处理高峰期连接池耗尽",
                                    "detail": "检查 repos/billing-service/src/PoolConfig.java 发现连接上限偏低",
                                },
                            }
                        },
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            def broken_llm(_prompt: str) -> str:
                raise RuntimeError("llm unavailable")

            res = kb_curator.distill_runbook_from_records(
                bot_root=root,
                alert_id="alrt_9988",
                llm_runner=broken_llm,
            )
            self.assertRegex(res["slug"], r"^[a-z0-9][a-z0-9_-]{1,62}$")
            self.assertEqual(res["source_alert_id"], "alrt_9988")
            self.assertIn("billing-service", res["repos"])
            self.assertIn("billing-service/src/PoolConfig.java", res["referenced_paths"])
            self.assertNotIn("12345678", res["markdown"])
            self.assertIn("<ID>", res["markdown"])

    def test_commit_runbook_rejects_traversal_and_builds_index(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)

            for bad_slug in ("../evil", "../../etc/passwd", "Upper_Slug", "a", "", "bad/slug", "-leading"):
                with self.assertRaises(ValueError):
                    kb_curator.commit_runbook(bot_root=root, slug=bad_slug, markdown="# Bad")

            fake_sk = "sk-" + "k" * 22
            r1 = kb_curator.commit_runbook(
                bot_root=root,
                slug="order-pay-timeout",
                title="支付网关超时排障",
                cues=["支付超时", "PaymentClient"],
                referenced_paths=["order-service/src/PaymentClient.java"],
                markdown=f"## 症状与触发条件\n密钥泄漏测试 {fake_sk} 与单号 77665544\n",
            )
            self.assertTrue(r1["ok"])
            rb1_path = Path(r1["path"])
            self.assertTrue(rb1_path.is_file())
            rb1_text = rb1_path.read_text(encoding="utf-8")
            self.assertIn("[REDACTED_SECRET]", rb1_text)
            self.assertNotIn(fake_sk, rb1_text)
            self.assertNotIn("77665544", rb1_text)

            r2 = kb_curator.commit_runbook(
                bot_root=root,
                slug="auth-role-missing",
                title="角色权限缺失核查",
                cues=["无权限", "角色同步"],
                referenced_paths=["auth-service/src/RoleSync.java"],
                markdown="## 症状与触发条件\n新分配角色未生效\n",
            )
            index_path = Path(r2["index_path"])
            self.assertTrue(index_path.is_file())
            index_text = index_path.read_text(encoding="utf-8")
            self.assertIn("`order-pay-timeout`", index_text)
            self.assertIn("支付网关超时排障", index_text)
            self.assertIn("支付超时、PaymentClient", index_text)
            self.assertIn("`runbooks/order-pay-timeout.md`", index_text)
            self.assertIn("`auth-role-missing`", index_text)
            self.assertIn("`runbooks/auth-role-missing.md`", index_text)

    def test_check_kb_and_domain_health_detects_broken_domain_hooks_and_stale_paths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            dom_dir = root / "my-domain"
            (dom_dir / "fast_tracks").mkdir(parents=True)
            (dom_dir / "post_actions").mkdir(parents=True)
            (dom_dir / "domain.json").write_text('{"scope_description": "健康测试域"}', encoding="utf-8")

            (dom_dir / "fast_tracks" / "ft_ok.py").write_text(
                "from bridge.hooks import FastTrackPlugin, FastTrackResult\n"
                "class OkFT(FastTrackPlugin):\n"
                "    name = 'ok_ft'\n"
                "    def match(self, q, ctx): return False\n"
                "    def execute(self, q, ctx): return None\n"
                "PLUGIN = OkFT()\n",
                encoding="utf-8",
            )
            (dom_dir / "post_actions" / "pa_ok.py").write_text(
                "from bridge.hooks import PostActionPlugin, PostActionResult\n"
                "class OkPA(PostActionPlugin):\n"
                "    name = 'ok_pa'\n"
                "    def match(self, q, r, ctx): return None\n"
                "    def run(self, payload, ctx): return PostActionResult(action_name='ok_pa', status='skipped_disabled')\n"
                "PLUGIN = OkPA()\n",
                encoding="utf-8",
            )

            repo_file = root / "bot-workspace" / "repos" / "order-service" / "src" / "Foo.java"
            repo_file.parent.mkdir(parents=True)
            repo_file.write_text("class Foo {}", encoding="utf-8")

            kb_curator.commit_runbook(
                bot_root=root,
                slug="order-foo-check",
                title="订单 Foo 核查",
                cues=["Foo"],
                referenced_paths=[
                    "order-service/src/Foo.java",
                    "repos/order-service/src/Foo.java",
                    "uncloned-service/src/NotClonedLocally.java",
                ],
                markdown="## 症状与触发条件\n正常引用测试\n",
            )

            cfg = {"domain_dir": str(dom_dir)}
            self.assertEqual(kb_curator.check_kb_and_domain_health(root, cfg), [])

            # Break domain.json, add broken fast_track & post_action, and delete Foo.java to simulate drift
            (dom_dir / "domain.json").write_text("{bad json", encoding="utf-8")
            (dom_dir / "fast_tracks" / "ft_broken.py").write_text("def broken(:\n    pass\n", encoding="utf-8")
            (dom_dir / "post_actions" / "pa_broken.py").write_text(
                "import nonexistent_qabot_module_xyz\n", encoding="utf-8"
            )
            repo_file.unlink()

            issues = kb_curator.check_kb_and_domain_health(root, cfg)
            joined = "\n".join(issues)
            self.assertTrue(any("domain.json" in item for item in issues), joined)
            self.assertTrue(any("ft_broken.py" in item for item in issues), joined)
            self.assertTrue(any("pa_broken.py" in item for item in issues), joined)
            self.assertTrue(any("Foo.java" in item and "order-foo-check.md" in item for item in issues), joined)
            self.assertFalse(any("uncloned-service" in item for item in issues), joined)


if __name__ == "__main__":
    unittest.main()
