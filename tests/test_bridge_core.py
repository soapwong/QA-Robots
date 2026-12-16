import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from bridge import bridge
from bridge.domain import DomainConfig, load_domain_config
from bridge.hooks import (
    FastTrackContext,
    FastTrackPlugin,
    FastTrackRegistry,
    FastTrackResult,
    PostActionContext,
    PostActionLedger,
    PostActionPlugin,
    PostActionRegistry,
    PostActionResult,
)
from bridge.im import IMAdapter, IncomingEvent, SendResult
from bridge.im_ring_buffer import apply_deterministic_output_guardrails


class _MockAdapter(IMAdapter):
    name = "mock"

    def __init__(self) -> None:
        self.sent_texts: list[tuple[str, str]] = []

    def build_stream_specs(self, cfg):
        return []

    def iter_events(self, spec, stop_event, *, log_fn):
        return iter([])

    def send_text(self, target, content, *, kind="reply"):
        self.sent_texts.append((kind, content))
        return SendResult(message_id=f"sent_{len(self.sent_texts)}")


class TestBridgeCore(unittest.TestCase):
    def test_trigger_sanitize_and_output_guardrails(self) -> None:
        self.assertEqual(bridge.parse_trigger("QABot 查一下报错", bot_name="QABot"), "查一下报错")
        self.assertIsNone(bridge.parse_trigger("hello world", bot_name="QABot"))
        sanitized = bridge.sanitize_reply_text("QABot 这是结果", bot_name="QABot")
        self.assertFalse(sanitized.startswith("QABot "))
        dummy_tok = "sk-" + "1234567890abcdef1234"
        guarded = apply_deterministic_output_guardrails(f"token={dummy_tok}", sanitize_fn=lambda s: bridge.sanitize_reply_text(s, bot_name="QABot"))
        self.assertIn("[REDACTED_SECRET]", guarded)
        self.assertNotIn(dummy_tok, guarded)

    def test_prompt_fingerprint_tracks_referenced_skills(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            skill_file = ws / "skills" / "demo" / "SKILL.md"
            skill_file.parent.mkdir(parents=True)
            skill_file.write_text("v1", encoding="utf-8")
            claude_md = ws / "CLAUDE.md"
            claude_md.write_text("请查阅 skills/demo/SKILL.md", encoding="utf-8")

            fp1 = bridge.get_prompt_fingerprint(claude_md, ws)
            skill_file.write_text("v2", encoding="utf-8")
            fp2 = bridge.get_prompt_fingerprint(claude_md, ws)
            self.assertTrue(fp1 and fp2)
            self.assertNotEqual(fp1, fp2)

    def test_session_store_invalidates_stale_fingerprint(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = bridge.SessionStore(Path(td) / "sessions.json", write_file=True)
            store.record_turn(
                session_id="sid-1",
                conversation_id="c1",
                sender_key="u1",
                question="q1",
                reply="r1",
                question_msg_id="qm1",
                reply_msg_id="rm1",
                prompt_fingerprint="fp-old",
            )
            self.assertIsNotNone(store.get_by_quoted_message("rm1", prompt_fingerprint="fp-old"))
            self.assertIsNone(store.get_by_quoted_message("rm1", prompt_fingerprint="fp-new"))

    def test_domain_and_hooks_dynamic_loading(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            dom_dir = Path(td) / "my-domain"
            (dom_dir / "fast_tracks").mkdir(parents=True)
            (dom_dir / "post_actions").mkdir(parents=True)
            (dom_dir / "domain.json").write_text('{"scope_description": "测试域"}', encoding="utf-8")
            (dom_dir / "fast_tracks" / "ft_demo.py").write_text(
                "from bridge.hooks import FastTrackPlugin, FastTrackResult\n"
                "class DemoFT(FastTrackPlugin):\n"
                "    name = 'demo_ft'\n"
                "    def match(self, q, ctx): return 'ORD-999' in q\n"
                "    def execute(self, q, ctx): return FastTrackResult(kind='demo_ft', reply='快速响应 ORD-999')\n"
                "PLUGIN = DemoFT()\n",
                encoding="utf-8",
            )
            (dom_dir / "post_actions" / "pa_demo.py").write_text(
                "from bridge.hooks import PostActionPlugin, PostActionResult\n"
                "class DemoPA(PostActionPlugin):\n"
                "    name = 'demo_pa'\n"
                "    def match(self, q, r, ctx): return {'id': '999'} if 'ORD-999' in r else None\n"
                "    def run(self, payload, ctx): return PostActionResult(action_name='demo_pa', status='prefilled', targets_label=payload['id'], notice_text='\\n已记录草稿')\n"
                "PLUGIN = DemoPA()\n",
                encoding="utf-8",
            )
            dom = load_domain_config({"domain_dir": str(dom_dir)})
            self.assertEqual(dom.scope_description, "测试域")
            prompt = bridge.build_direct_classify_prompt("查 ORD-999", domain=dom)
            self.assertIn("测试域", prompt)

            ft_reg = FastTrackRegistry.from_domain_dir(dom_dir)
            ft_res = ft_reg.try_execute("查 ORD-999", FastTrackContext(bot_root=Path(td), tools_dir=Path(td), cfg={}))
            self.assertIsNotNone(ft_res)
            self.assertEqual(ft_res.kind, "demo_ft")

            pa_reg = PostActionRegistry.from_domain_dir(dom_dir)
            ledger = PostActionLedger(Path(td) / "pa.json")
            pa_res = pa_reg.run_matching(
                "查 ORD-999",
                "已定位 ORD-999",
                bot_root=Path(td),
                tools_dir=Path(td),
                cfg={"post_actions": {"demo_pa": {"enabled": True, "cooldown_sec": 60}}},
                ledger=ledger,
                requester="Tester",
            )
            self.assertEqual(len(pa_res), 1)
            self.assertEqual(pa_res[0].status, "prefilled")

            # Second immediate call hits cooldown
            pa_res2 = pa_reg.run_matching(
                "查 ORD-999",
                "已定位 ORD-999",
                bot_root=Path(td),
                tools_dir=Path(td),
                cfg={"post_actions": {"demo_pa": {"enabled": True, "cooldown_sec": 60}}},
                ledger=ledger,
                requester="Tester",
            )
            self.assertEqual(pa_res2[0].status, "skipped_cooldown")

    def test_handle_event_group_allowlist_and_pause(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pause_path = Path(td) / "paused.json"
            cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"g1": "测试群"},
                "direct_chat_mode": "off",
            }
            adapter = _MockAdapter()
            limiter = bridge.DedupAndRateLimiter()
            pool = ThreadPoolExecutor(max_workers=1)
            orig_load_cfg = bridge.load_config
            orig_pause = bridge.AUTO_REPLY_PAUSE_PATH
            try:
                bridge.load_config = lambda *_a, **_kw: cfg  # type: ignore[assignment]
                bridge.AUTO_REPLY_PAUSE_PATH = pause_path

                # Unauthorized group ignored
                ev_bad = IncomingEvent("e1", "m1", "g_evil", False, "u1", "", "User", "QABot 查一下")
                self.assertFalse(bridge.handle_event(ev_bad, adapter=adapter, limiter=limiter, executor=pool))

                # Paused mode skips
                bridge.set_auto_reply_paused(True, path=pause_path)
                ev_ok = IncomingEvent("e2", "m2", "g1", False, "u1", "", "User", "QABot 查一下")
                self.assertFalse(bridge.handle_event(ev_ok, adapter=adapter, limiter=limiter, executor=pool))
            finally:
                bridge.load_config = orig_load_cfg  # type: ignore[assignment]
                bridge.AUTO_REPLY_PAUSE_PATH = orig_pause
                pool.shutdown(wait=False)


if __name__ == "__main__":
    unittest.main()
