import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

if "fcntl" not in sys.modules:
    try:
        import fcntl  # noqa: F401
    except ImportError:
        sys.modules["fcntl"] = types.SimpleNamespace(
            LOCK_SH=1,
            LOCK_EX=2,
            LOCK_NB=4,
            LOCK_UN=8,
            flock=lambda *args, **kwargs: None,
        )

from bridge import bridge, review_queue
from bridge.domain import DomainConfig
from bridge.hooks import FastTrackPlugin, FastTrackRegistry, FastTrackResult
from bridge.im import ChatMessage, IMAdapter, IncomingEvent, ReplyTarget, SendResult


class _RecordingAdapter(IMAdapter):
    name = "recording_mock"

    def __init__(self, *, support_update: bool = False) -> None:
        self.support_update = support_update
        self.events_log: list[str] = []
        self.sent: list[tuple[str, str, str]] = []
        self.updated: list[tuple[str, str]] = []
        self.recent_messages: list[ChatMessage] = []
        self._lock = threading.Lock()

    def build_stream_specs(self, cfg):
        return []

    def iter_events(self, spec, stop_event, *, log_fn):
        return iter([])

    def send_text(self, target: ReplyTarget, content: str, *, kind: str = "reply") -> SendResult:
        with self._lock:
            mid = f"msg_out_{len(self.sent) + 1}"
            self.sent.append((kind, content, mid))
            self.events_log.append(f"send:{kind}:{mid}")
            return SendResult(message_id=mid)

    def update_text(self, target: ReplyTarget, message_id: str, content: str) -> bool:
        with self._lock:
            self.events_log.append(f"update:{message_id}")
            if not self.support_update:
                return False
            self.updated.append((message_id, content))
            return True

    def fetch_recent_messages(self, target: ReplyTarget, **kwargs) -> list[ChatMessage]:
        return list(self.recent_messages)

    def extract_image_refs(self, text: str) -> list[str]:
        import re

        return re.findall(r"\[IMG:([A-Za-z0-9_-]+)\]", text or "")

    def replace_image_refs(self, text: str, render) -> str:
        import re

        return re.sub(r"\[IMG:([A-Za-z0-9_-]+)\]", lambda m: render(m.group(1)), text or "").strip()

    def download_image(self, target: ReplyTarget, media_id: str, dest_dir: Path) -> Path:
        self.events_log.append(f"download_img:{media_id}")
        dest_dir.mkdir(parents=True, exist_ok=True)
        img_file = dest_dir / f"{media_id}.png"
        img_file.write_bytes(b"\x89PNG\r\n\x1a\nfakepng")
        return img_file


class _QuickOrderFastTrack(FastTrackPlugin):
    name = "quick_order_ft"

    def match(self, question: str, ctx) -> bool:
        return "FT-ORDER-77" in question

    def execute(self, question: str, ctx) -> FastTrackResult | None:
        return FastTrackResult(kind="quick_order_ft", reply="直通车秒回：FT-ORDER-77 状态正常")


def _wait_until(predicate, timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


class TestV2BridgeFeatures(unittest.TestCase):
    def test_im_adapter_default_update_text_returns_false(self) -> None:
        class _MinimalAdapter(IMAdapter):
            def build_stream_specs(self, cfg):
                return []

            def iter_events(self, spec, stop_event, *, log_fn):
                return iter([])

            def send_text(self, target, content, *, kind="reply"):
                return SendResult(message_id="m1")

        ad = _MinimalAdapter()
        self.assertFalse(ad.update_text(ReplyTarget("c1", False), "m1", "updated"))

    def test_review_queue_crud_cap_and_intercept_beacon(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.assertEqual(review_queue.load_review_queue(root)["items"], [])

            for idx in range(105):
                review_queue.enqueue_review_item(
                    root,
                    {
                        "id": f"rev-item-{idx}",
                        "task_id": f"t-{idx}",
                        "audit_id": f"a-{idx}",
                        "session_id": f"s-{idx}",
                        "prompt_fingerprint": "fp1",
                        "risk_reasons": ["timeout_wrapup", "timeout_wrapup"],
                        "conversation_id": "g1",
                        "chat_title": "研发群",
                        "is_direct": False,
                        "question": f"q-{idx}",
                        "draft_reply": f"draft-{idx}",
                    },
                )

            loaded = review_queue.load_review_queue(root)
            self.assertEqual(len(loaded["items"]), 100)
            newest = loaded["items"][0]
            self.assertEqual(newest["id"], "rev-item-104")
            self.assertEqual(newest["status"], "pending_review")
            self.assertEqual(newest["risk_reasons"], ["timeout_wrapup"])

            updated = review_queue.update_review_item_status(
                root,
                "rev-item-104",
                status="sent",
                final_reply="人工确认版回复",
                sent_message_id="im-msg-99",
            )
            self.assertIsNotNone(updated)
            assert updated is not None
            self.assertEqual(updated["status"], "sent")
            self.assertEqual(updated["final_reply"], "人工确认版回复")
            self.assertEqual(updated["sent_message_id"], "im-msg-99")

            with self.assertRaises(ValueError):
                review_queue.request_task_draft_intercept(root, "../escape")

            beacon_path = review_queue.request_task_draft_intercept(root, "bridge-task-1", reason="manual_intercept")
            self.assertTrue(beacon_path.is_file())
            consumed = review_queue.consume_task_draft_intercept(root, "bridge-task-1")
            self.assertIsNotNone(consumed)
            assert consumed is not None
            self.assertEqual(consumed["reason"], "manual_intercept")
            self.assertFalse(beacon_path.exists())
            self.assertIsNone(review_queue.consume_task_draft_intercept(root, "bridge-task-1"))

    def test_group_quoted_bot_continuation_and_courtesy_filter(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"grp_1": "测试群"},
                "ack_reply_text": "收到，正在排查...",
                "group_clarify_enabled": False,
            }
            adapter = _RecordingAdapter()
            limiter = bridge.DedupAndRateLimiter()
            tracker = bridge.TaskTracker(root / "tasks.json", write_file=False)
            sent_store = bridge.SentMessageStore(root / "sent.json", write_file=False)
            session_store = bridge.SessionStore(root / "sessions.json", write_file=False)
            fp = "fp-curr"
            sent_store.record("grp_1", message_id="bot_reply_1", kind="reply", content="初版结论")
            session_store.record_turn(
                session_id="sid-prev-1",
                conversation_id="grp_1",
                sender_key="u1",
                sender_name="Alice",
                question="为什么接口 500",
                reply="初版结论",
                question_msg_id="q_prev_1",
                reply_msg_id="bot_reply_1",
                prompt_fingerprint=fp,
            )

            captured_calls: list[dict] = []

            def fake_ask_bot_detailed(question: str, **kwargs):
                captured_calls.append({"question": question, **kwargs})
                return ("追问结论", root / "aud.json", {"audit_id": "aud-2", "session_id": "sid-prev-2", "turn_count": 2})

            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(bridge, "get_prompt_fingerprint", return_value=fp),
                mock.patch.object(bridge, "ask_bot_detailed", side_effect=fake_ask_bot_detailed),
                ThreadPoolExecutor(max_workers=2) as pool,
            ):
                # Courtesy reply quoting bot should be ignored
                for courtesy in ("谢谢", "收到！", "OK", "辛苦了"):
                    ev_courtesy = IncomingEvent(
                        f"ev_{courtesy}",
                        f"m_{courtesy}",
                        "grp_1",
                        False,
                        "u1",
                        "",
                        "Alice",
                        courtesy,
                        quoted_content="初版结论",
                        quoted_message_id="bot_reply_1",
                    )
                    self.assertFalse(
                        bridge.handle_event(
                            ev_courtesy,
                            adapter=adapter,
                            limiter=limiter,
                            executor=pool,
                            tracker=tracker,
                            session_store=session_store,
                            sent_store=sent_store,
                        )
                    )

                # Non-quoted message without trigger word in group is ignored
                ev_no_quote = IncomingEvent("ev_nq", "m_nq", "grp_1", False, "u1", "", "Alice", "那 prod 环境呢？")
                self.assertFalse(
                    bridge.handle_event(
                        ev_no_quote,
                        adapter=adapter,
                        limiter=limiter,
                        executor=pool,
                        tracker=tracker,
                        session_store=session_store,
                        sent_store=sent_store,
                    )
                )

                # Quoted bot follow-up without trigger word is accepted and resumes session!
                ev_followup = IncomingEvent(
                    "ev_fu",
                    "m_fu",
                    "grp_1",
                    False,
                    "u1",
                    "",
                    "Alice",
                    "那 prod 环境呢？",
                    quoted_content="初版结论",
                    quoted_message_id="bot_reply_1",
                )
                self.assertTrue(
                    bridge.handle_event(
                        ev_followup,
                        adapter=adapter,
                        limiter=limiter,
                        executor=pool,
                        tracker=tracker,
                        session_store=session_store,
                        sent_store=sent_store,
                    )
                )
                self.assertTrue(_wait_until(lambda: len(captured_calls) == 1 and tracker.active_count() == 0))

            self.assertEqual(captured_calls[0]["question"], "那 prod 环境呢？")
            self.assertEqual(captured_calls[0]["resume_session_id"], "sid-prev-1")
            self.assertEqual(captured_calls[0]["resume_mode"], "quoted_reply")

    def test_group_clarify_skips_ack_and_ignores_personal_on_explicit_trigger(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"grp_1": "测试群"},
                "ack_reply_text": "收到，正在排查...",
                "group_clarify_enabled": True,
            }
            adapter = _RecordingAdapter()
            limiter = bridge.DedupAndRateLimiter()
            tracker = bridge.TaskTracker(root / "tasks.json", write_file=False)
            session_store = bridge.SessionStore(root / "sessions.json", write_file=False)

            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(
                    bridge,
                    "select_direct_chat_turn_detailed",
                    return_value=("CLARIFY", None, "请补充一下具体的订单号或用户 ID？"),
                ),
                mock.patch.object(bridge, "ask_bot_detailed") as m_ask,
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev = IncomingEvent("e_c1", "m_c1", "grp_1", False, "u1", "", "Bob", "QABot 帮我查一下为什么失败了")
                self.assertTrue(
                    bridge.handle_event(
                        ev,
                        adapter=adapter,
                        limiter=limiter,
                        executor=pool,
                        tracker=tracker,
                        session_store=session_store,
                    )
                )
                self.assertTrue(_wait_until(lambda: len(adapter.sent) == 1 and tracker.active_count() == 0))
                m_ask.assert_not_called()

            # Zero ACK spam — only 1 clarify message sent!
            self.assertEqual(len(adapter.sent), 1)
            self.assertEqual(adapter.sent[0][0], "clarify")
            self.assertIn("订单号", adapter.sent[0][1])
            cands = session_store.list_candidates_for_conversation("grp_1", sender_key="u1")
            self.assertEqual(len(cands), 1)
            self.assertTrue(cands[0]["pending_clarify"])

            # Explicit trigger in group ignores PERSONAL verdict from classifier and still executes ask_bot_detailed
            adapter2 = _RecordingAdapter()
            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(bridge, "select_direct_chat_turn_detailed", return_value=("PERSONAL", None, "")),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=("正式排查回复", root / "a.json", {"audit_id": "a1", "session_id": "s1"}),
                ) as m_ask2,
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev2 = IncomingEvent("e_c2", "m_c2", "grp_1", False, "u1", "", "Bob", "QABot 今晚发布窗口配置在哪")
                self.assertTrue(bridge.handle_event(ev2, adapter=adapter2, limiter=limiter, executor=pool, tracker=tracker))
                self.assertTrue(_wait_until(lambda: m_ask2.called and tracker.active_count() == 0))
            self.assertEqual([k for k, _, _ in adapter2.sent], ["ack", "reply"])

    def test_adaptive_ack_ordering_fast_track_no_ack_vs_image_early_ack(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"grp_1": "测试群"},
                "ack_reply_text": "收到，正在排查中...",
                "fast_track_enabled": True,
                "group_clarify_enabled": False,
            }
            ft_reg = FastTrackRegistry([_QuickOrderFastTrack()])

            # 1) FastTrack hit -> 1 single reply message, ZERO ACK!
            ad_ft = _RecordingAdapter()
            limiter = bridge.DedupAndRateLimiter()
            tracker = bridge.TaskTracker(root / "tasks.json", write_file=False)
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "AUDIT_DIR", root / "runtime" / "audit"),
                mock.patch.object(bridge, "CLAUDE_CONFIG_DIR", root / "runtime" / "claude"),
                mock.patch.object(bridge, "EXPORTS_DIR", root / "runtime" / "exports"),
                mock.patch.object(bridge, "load_config", return_value=cfg),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev_ft = IncomingEvent("e_ft", "m_ft", "grp_1", False, "u1", "", "Alice", "QABot 查 FT-ORDER-77")
                self.assertTrue(
                    bridge.handle_event(
                        ev_ft,
                        adapter=ad_ft,
                        limiter=limiter,
                        executor=pool,
                        tracker=tracker,
                        fast_track_registry=ft_reg,
                    )
                )
                self.assertTrue(_wait_until(lambda: len(ad_ft.sent) == 1 and tracker.active_count() == 0))

            self.assertEqual(len(ad_ft.sent), 1)
            self.assertEqual(ad_ft.sent[0][0], "reply")
            self.assertIn("FT-ORDER-77", ad_ft.sent[0][1])

            # 2) Image question -> ACK is sent BEFORE download_image / vision!
            ad_img = _RecordingAdapter()
            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(
                    bridge,
                    "describe_image_with_vision",
                    return_value={"type": "CONTENT", "text": "报错页面 NullPointer"},
                ),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=("图片排查结果", root / "a_img.json", {"audit_id": "a_img", "session_id": "s_img"}),
                ),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev_img = IncomingEvent("e_img", "m_img", "grp_1", False, "u1", "", "Alice", "QABot [IMG:media_99] 看看这个报错")
                self.assertTrue(
                    bridge.handle_event(
                        ev_img,
                        adapter=ad_img,
                        limiter=limiter,
                        executor=pool,
                        tracker=tracker,
                        fast_track_registry=ft_reg,
                    )
                )
                self.assertTrue(_wait_until(lambda: len(ad_img.sent) == 2 and tracker.active_count() == 0))

            # Verify exact ordering: send:ack happened BEFORE download_img:media_99, and no duplicate ACK was sent!
            self.assertEqual(ad_img.events_log[0], "send:ack:msg_out_1")
            self.assertEqual(ad_img.events_log[1], "download_img:media_99")
            self.assertEqual(ad_img.events_log[2], "send:reply:msg_out_2")

    def test_in_flight_preemption_supersede_merges_question_steps_and_preserves_ack(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"grp_1": "测试群"},
                "ack_reply_text": "收到，正在排查中...",
                "in_flight_merge_enabled": True,
                "group_clarify_enabled": False,
                "progress_heartbeat_sec": 0,
            }
            adapter = _RecordingAdapter()
            limiter = bridge.DedupAndRateLimiter()
            tracker = bridge.TaskTracker(root / "tasks.json", write_file=False)
            sent_store = bridge.SentMessageStore(root / "sent.json", write_file=False)

            first_running = threading.Event()
            merged_calls: list[dict] = []

            def fake_ask(question: str, **kwargs):
                on_progress = kwargs.get("on_progress")
                should_cancel = kwargs.get("should_cancel")
                if "补充一下" not in question:
                    if on_progress:
                        on_progress("读取文件", "OrderService.java")
                    first_running.set()
                    for _ in range(100):
                        if should_cancel and should_cancel():
                            raise bridge.TaskCancelledError("superseded")
                        time.sleep(0.02)
                    return ("旧回答不应发出", root / "a_old.json", {"audit_id": "a_old"})
                merged_calls.append({"question": question, **kwargs})
                return ("合并后的最终结论", root / "a_new.json", {"audit_id": "a_new", "session_id": "s_merged"})

            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(bridge, "ask_bot_detailed", side_effect=fake_ask),
                ThreadPoolExecutor(max_workers=2) as pool,
            ):
                ev1 = IncomingEvent("e1", "m1", "grp_1", False, "u1", "", "Alice", "QABot 查一下订单 8899 超时")
                self.assertTrue(
                    bridge.handle_event(ev1, adapter=adapter, limiter=limiter, executor=pool, tracker=tracker, sent_store=sent_store)
                )
                self.assertTrue(first_running.wait(timeout=2.0))

                # User quotes the bot's initial ACK message to add supplement info while task 1 is in-flight!
                ack_mid = adapter.sent[0][2]
                ev2 = IncomingEvent(
                    "e2",
                    "m2",
                    "grp_1",
                    False,
                    "u1",
                    "",
                    "Alice",
                    "补充一下，是 prod 环境刚刚 14:00 发生的",
                    quoted_message_id=ack_mid,
                )
                self.assertTrue(
                    bridge.handle_event(ev2, adapter=adapter, limiter=limiter, executor=pool, tracker=tracker, sent_store=sent_store)
                )
                self.assertTrue(_wait_until(lambda: len(merged_calls) == 1 and tracker.active_count() == 0))

            # Only 1 ACK + 1 final merged reply (no second ACK, no error reply from cancelled task 1!)
            self.assertEqual([k for k, _, _ in adapter.sent], ["ack", "reply"])
            self.assertEqual(adapter.sent[1][1], "合并后的最终结论")
            self.assertIn("订单 8899 超时", merged_calls[0]["question"])
            self.assertIn("补充一下，是 prod 环境", merged_calls[0]["question"])
            self.assertEqual(
                merged_calls[0]["verified_steps_carryover"],
                [{"label": "读取文件", "detail": "OrderService.java"}],
            )
            recent_stages = [t["stage"] for t in tracker._snapshot_locked()["recent"]]
            self.assertIn("superseded", recent_stages)

    def test_progress_heartbeat_update_in_place_and_fallback_send(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"grp_1": "测试群"},
                "ack_reply_text": "收到，正在排查中...",
                "group_clarify_enabled": False,
                "progress_heartbeat_sec": 0.02,
            }

            def fake_slow_ask(question: str, **kwargs):
                on_progress = kwargs.get("on_progress")
                assert on_progress is not None
                on_progress("检索代码", "OrderController")
                time.sleep(0.04)
                on_progress("只读查库", "schema: app_db")
                return ("排查完毕", root / "a_hb.json", {"audit_id": "a_hb", "session_id": "s_hb"})

            # Case A: Adapter supports update_text -> edits ACK in-place!
            ad_edit = _RecordingAdapter(support_update=True)
            sent_store_a = bridge.SentMessageStore(root / "sent_a.json", write_file=False)
            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(bridge, "ask_bot_detailed", side_effect=fake_slow_ask),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev = IncomingEvent("eh1", "mh1", "grp_1", False, "u1", "", "Alice", "QABot 慢排查测试")
                bridge.handle_event(ev, adapter=ad_edit, limiter=bridge.DedupAndRateLimiter(), executor=pool, sent_store=sent_store_a)
                self.assertTrue(_wait_until(lambda: any(k == "reply" for k, _, _ in ad_edit.sent)))

            self.assertEqual([k for k, _, _ in ad_edit.sent], ["ack", "reply"])
            self.assertEqual(len(ad_edit.updated), 1)
            self.assertEqual(ad_edit.updated[0][0], "msg_out_1")
            self.assertIn("排查进展：已完成检索代码、只读查库", ad_edit.updated[0][1])

            # Case B: Adapter returns False on update_text -> sends 1 progress message & records in SentMessageStore!
            ad_fallback = _RecordingAdapter(support_update=False)
            sent_store_b = bridge.SentMessageStore(root / "sent_b.json", write_file=False)
            with (
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(bridge, "ask_bot_detailed", side_effect=fake_slow_ask),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev2 = IncomingEvent("eh2", "mh2", "grp_1", False, "u1", "", "Alice", "QABot 慢排查回退测试")
                bridge.handle_event(ev2, adapter=ad_fallback, limiter=bridge.DedupAndRateLimiter(), executor=pool, sent_store=sent_store_b)
                self.assertTrue(_wait_until(lambda: any(k == "reply" for k, _, _ in ad_fallback.sent)))

            self.assertEqual([k for k, _, _ in ad_fallback.sent], ["ack", "progress", "reply"])
            progress_mid = ad_fallback.sent[1][2]
            self.assertTrue(sent_store_b.has_message_id(progress_mid))

    def test_tiered_review_gate_auto_guard_review_pause_draft_and_cli_intercept(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pause_path = root / "runtime" / "auto-reply-paused.json"
            base_cfg = {
                "bot_name": "QABot",
                "allowed_groups": {"grp_guard": "风控群", "grp_review": "严审群", "grp_auto": "普通群"},
                "ack_reply_text": "收到，正在排查...",
                "group_clarify_enabled": False,
                "default_group_delivery_mode": "auto",
                "group_delivery_modes": {"grp_guard": "auto_guard", "grp_review": "review"},
                "pause_mode": "stage_draft",
            }

            # 1) auto_guard + timeout_wrapup -> sends ACK + hold notice, stages into review-queue.json!
            ad1 = _RecordingAdapter()
            tracker1 = bridge.TaskTracker(root / "tasks1.json", write_file=False)
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "AUTO_REPLY_PAUSE_PATH", pause_path),
                mock.patch.object(bridge, "load_config", return_value=base_cfg),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=(
                        "超时收口草稿结论",
                        root / "aud_wrap.json",
                        {"audit_id": "aud_wrap", "session_id": "sid_w", "timeout_wrapup": True, "steps": [{"label": "只读查库", "detail": "ok"}]},
                    ),
                ),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev1 = IncomingEvent("eg1", "mg1", "grp_guard", False, "u1", "", "Alice", "QABot 查复杂慢问题")
                self.assertTrue(bridge.handle_event(ev1, adapter=ad1, limiter=bridge.DedupAndRateLimiter(), executor=pool, tracker=tracker1))
                self.assertTrue(_wait_until(lambda: tracker1.active_count() == 0 and len(tracker1._snapshot_locked()["recent"]) == 1))

            self.assertEqual([k for k, _, _ in ad1.sent], ["ack", "quick"])
            self.assertIn("复核后回复", ad1.sent[1][1])
            self.assertEqual(tracker1._snapshot_locked()["recent"][0]["stage"], "awaiting_review")
            q_items = review_queue.load_review_queue(root)["items"]
            self.assertEqual(len(q_items), 1)
            self.assertIn("timeout_wrapup", q_items[0]["risk_reasons"])
            self.assertEqual(q_items[0]["draft_reply"], "超时收口草稿结论")

            # 2) review mode -> completely silent on IM (0 messages), staged with policy_review!
            ad2 = _RecordingAdapter()
            tracker2 = bridge.TaskTracker(root / "tasks2.json", write_file=False)
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "AUTO_REPLY_PAUSE_PATH", pause_path),
                mock.patch.object(bridge, "load_config", return_value=base_cfg),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=("严审群草稿", root / "aud_rev.json", {"audit_id": "aud_rev", "session_id": "sid_r", "steps": []}),
                ),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev2 = IncomingEvent("eg2", "mg2", "grp_review", False, "u2", "", "Bob", "QABot 查敏感配置")
                self.assertTrue(bridge.handle_event(ev2, adapter=ad2, limiter=bridge.DedupAndRateLimiter(), executor=pool, tracker=tracker2))
                self.assertTrue(_wait_until(lambda: tracker2.active_count() == 0 and len(tracker2._snapshot_locked()["recent"]) == 1))

            self.assertEqual(ad2.sent, [])
            q_items = review_queue.load_review_queue(root)["items"]
            self.assertEqual(len(q_items), 2)
            self.assertIn("policy_review", q_items[0]["risk_reasons"])

            # 3) --intercept-draft <task_id> on an auto group task intercepts before send!
            ad3 = _RecordingAdapter()
            tracker3 = bridge.TaskTracker(root / "tasks3.json", write_file=False)
            in_sandbox = threading.Event()
            allow_finish = threading.Event()
            running_tid_box: list[str] = []

            def interceptable_ask(question: str, **kwargs):
                running_tid_box.append(kwargs["task_id"])
                in_sandbox.set()
                allow_finish.wait(timeout=2.0)
                return ("被拦截的草稿", root / "aud_int.json", {"audit_id": "aud_int", "session_id": "sid_i", "steps": []})

            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "AUTO_REPLY_PAUSE_PATH", pause_path),
                mock.patch.object(bridge, "load_config", return_value=base_cfg),
                mock.patch.object(bridge, "ask_bot_detailed", side_effect=interceptable_ask),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev3 = IncomingEvent("eg3", "mg3", "grp_auto", False, "u3", "", "Carol", "QABot 查运行中拦截")
                self.assertTrue(bridge.handle_event(ev3, adapter=ad3, limiter=bridge.DedupAndRateLimiter(), executor=pool, tracker=tracker3))
                self.assertTrue(in_sandbox.wait(timeout=2.0))
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc = bridge.main(["--intercept-draft", running_tid_box[0]])
                self.assertEqual(rc, 0)
                self.assertTrue(json.loads(buf.getvalue())["ok"])
                allow_finish.set()
                self.assertTrue(_wait_until(lambda: tracker3.active_count() == 0 and len(tracker3._snapshot_locked()["recent"]) == 1))

            self.assertEqual([k for k, _, _ in ad3.sent], ["ack", "quick"])
            q_items = review_queue.load_review_queue(root)["items"]
            self.assertEqual(len(q_items), 3)
            self.assertIn("manual_intercept", q_items[0]["risk_reasons"])

            # 4) Paused with pause_mode == "stage_draft" runs silently and stages paused_stage_draft!
            ad4 = _RecordingAdapter()
            tracker4 = bridge.TaskTracker(root / "tasks4.json", write_file=False)
            bridge.set_auto_reply_paused(True, reason="夜间静音攒草稿", path=pause_path)
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "AUTO_REPLY_PAUSE_PATH", pause_path),
                mock.patch.object(bridge, "load_config", return_value=base_cfg),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=("暂停期静默草稿", root / "aud_p.json", {"audit_id": "aud_p", "session_id": "sid_p", "steps": []}),
                ),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev4 = IncomingEvent("eg4", "mg4", "grp_auto", False, "u4", "", "Dave", "QABot 夜间提问")
                self.assertTrue(bridge.handle_event(ev4, adapter=ad4, limiter=bridge.DedupAndRateLimiter(), executor=pool, tracker=tracker4))
                self.assertTrue(_wait_until(lambda: tracker4.active_count() == 0 and len(tracker4._snapshot_locked()["recent"]) == 1))

            self.assertEqual(ad4.sent, [])
            q_items = review_queue.load_review_queue(root)["items"]
            self.assertEqual(len(q_items), 4)
            self.assertIn("paused_stage_draft", q_items[0]["risk_reasons"])

    def test_verifier_meta_original_draft_elapsed_ms_steps_summary_and_uncertain(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = {
                "bot_name": "QABot",
                "verifier_enabled": True,
                "verifier_min_steps": 0,
                "fast_track_enabled": False,
            }
            calls: list[list[str]] = []

            def fake_subproc_run(cmd, **kwargs):
                calls.append(list(cmd))
                if len(calls) == 1:
                    out = json.dumps({"type": "result", "result": "初稿结论：状态为 1", "session_id": "s-v1", "is_error": False})
                else:
                    out = json.dumps(
                        {
                            "type": "result",
                            "result": json.dumps(
                                {
                                    "verdict": "REVISE",
                                    "issues": [{"severity": "high", "claim": "状态为 1", "fact": "源码枚举 2 才是已支付"}],
                                    "revised_reply": "修正后结论：状态 2 为已支付",
                                },
                                ensure_ascii=False,
                            ),
                            "is_error": False,
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "WORKSPACE_DIR", root),
                mock.patch.object(bridge, "CLAUDE_CONFIG_DIR", root / "claude"),
                mock.patch.object(bridge, "AUDIT_DIR", root / "audit"),
                mock.patch.object(bridge, "EXPORTS_DIR", root / "exports"),
                mock.patch.object(bridge, "load_config", return_value=cfg),
                mock.patch.object(bridge.subprocess, "run", side_effect=fake_subproc_run),
            ):
                reply, _apath, audit = bridge.ask_bot_detailed("状态码含义是什么")

            self.assertEqual(reply, "修正后结论：状态 2 为已支付")
            v_meta = audit["verifier"]
            self.assertIsNotNone(v_meta)
            self.assertEqual(v_meta["status"], "revise")
            self.assertEqual(v_meta["original_draft"], "初稿结论：状态为 1")
            self.assertIsInstance(v_meta["elapsed_ms"], int)
            self.assertGreaterEqual(v_meta["elapsed_ms"], 0)

            # UNCERTAIN verdict parsing & risk flagging
            uncertain_parsed = bridge.parse_verifier_result('{"verdict": "UNCERTAIN", "issues": [{"severity": "medium", "claim": "x", "fact": "y"}], "revised_reply": ""}')
            self.assertIsNotNone(uncertain_parsed)
            assert uncertain_parsed is not None
            self.assertEqual(uncertain_parsed["verdict"], "UNCERTAIN")
            risks = bridge.compute_delivery_risk_reasons({"verifier": {"status": "uncertain"}}, bot_root=root)
            self.assertIn("verifier_flagged", risks)

    def test_cross_repo_human_takeover_override_schema_and_task_extra(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ov_path = root / "human-takeover-override.json"

            # Node plugin writes global_cleared_at / conversations / users with cleared_at
            ov_path.write_text(
                json.dumps(
                    {
                        "global_cleared_at": 1700000100,
                        "conversations": {"conv_node": {"cleared_at": 1700000500, "label": "Alice"}},
                        "users": {"uid_node": {"clearedAt": 1700000600000, "label": "Bob"}},
                        "updated_at": 1700000600000,
                    }
                ),
                encoding="utf-8",
            )
            ov = bridge.read_human_takeover_override(ov_path)
            self.assertEqual(ov["global_cleared_after"], 1700000100.0)
            self.assertEqual(
                bridge.get_human_takeover_cleared_after(conversation_id="conv_node", path=ov_path),
                1700000500.0,
            )
            self.assertEqual(
                bridge.get_human_takeover_cleared_after(sender_id="uid_node", path=ov_path),
                1700000600.0,
            )

            # Python clear_human_takeover_cooldown writes BOTH canonical and Node-mirrored keys
            written = bridge.clear_human_takeover_cooldown(
                conversation_id="conv_py",
                user_id="uid_py",
                label="测试解除",
                now=1700000900.0,
                path=ov_path,
            )
            self.assertEqual(written["by_conv"]["conv_py"]["cleared_after"], 1700000900.0)
            self.assertEqual(written["conversations"]["conv_py"]["cleared_at"], 1700000900.0)
            self.assertEqual(written["by_user"]["uid_py"]["cleared_after"], 1700000900.0)
            self.assertEqual(written["users"]["uid_py"]["cleared_at"], 1700000900.0)
            self.assertIn("global_cleared_at", written)

            # skipped_human_takeover records last_human_ts and cooldown_until on task item
            now_sec = time.time()
            adapter = _RecordingAdapter()
            adapter.recent_messages = [
                ChatMessage("hm1", "12:00:00", now_sec - 30.0, "Owner", "u_owner", "owner_human", "我先人工回复你")
            ]
            cfg = {
                "bot_name": "QABot",
                "direct_chat_mode": "all",
                "direct_require_trigger": False,
                "direct_debounce_sec": 0,
                "direct_human_takeover_cooldown_sec": 600,
            }
            tracker = bridge.TaskTracker(root / "tasks.json", write_file=False)
            with (
                mock.patch.object(bridge, "HUMAN_TAKEOVER_OVERRIDE_PATH", ov_path),
                mock.patch.object(bridge, "load_config", return_value=cfg),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                ev_dm = IncomingEvent("edm1", "mdm1", "conv_dm_1", True, "u_peer", "", "Peer", "请问怎么配置")
                self.assertTrue(bridge.handle_event(ev_dm, adapter=adapter, limiter=bridge.DedupAndRateLimiter(), executor=pool, tracker=tracker))
                self.assertTrue(_wait_until(lambda: len(tracker._snapshot_locked()["recent"]) == 1))

            finished_item = tracker._snapshot_locked()["recent"][0]
            self.assertEqual(finished_item["stage"], "skipped_human_takeover")
            self.assertAlmostEqual(finished_item["last_human_ts"], now_sec - 30.0, places=1)
            self.assertGreater(finished_item["cooldown_until"], int(now_sec * 1000))

    def test_commit_reply_cli_updates_sent_store_sessions_review_queue_and_prompt_correction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "config.json").write_text(json.dumps({"bot_name": "QABot", "allowed_groups": {"grp_1": "研发群"}}), encoding="utf-8")
            rev = review_queue.enqueue_review_item(
                root,
                {
                    "id": "rev-demo-1",
                    "task_id": "t-1",
                    "audit_id": "a-1",
                    "session_id": "sid-human-1",
                    "prompt_fingerprint": "fp-1",
                    "risk_reasons": ["timeout_wrapup"],
                    "conversation_id": "grp_1",
                    "is_direct": False,
                    "ref_msg_id": "q_msg_1",
                    "ref_sender_id": "u_alice",
                    "sender_name": "Alice",
                    "question": "退款接口超时阈值是多少",
                    "draft_reply": "机器初稿：默认 30 秒",
                },
            )
            payload_path = root / "commit_payload.json"
            payload_path.write_text(
                json.dumps(
                    {
                        "review_id": rev["id"],
                        "conversation_id": "grp_1",
                        "is_direct": False,
                        "sender_id": "u_alice",
                        "sender_name": "Alice",
                        "ref_msg_id": "q_msg_1",
                        "question": "退款接口超时阈值是多少",
                        "content": "人工订正：退款接口实际超时阈值是 15 秒（见 gateway.yml）。",
                        "session_id": "sid-human-1",
                        "human_edited": True,
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            adapter = _RecordingAdapter()
            sent_path = root / "runtime" / "sent-messages.json"
            sess_path = root / "runtime" / "sessions.json"
            buf = io.StringIO()
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "SENT_MESSAGES_STATE_PATH", sent_path),
                mock.patch.object(bridge, "SESSIONS_STATE_PATH", sess_path),
                mock.patch.object(bridge, "get_prompt_fingerprint", return_value="fp-1"),
                mock.patch.object(bridge, "create_im_adapter", return_value=adapter),
                redirect_stdout(buf),
            ):
                rc = bridge.main(["--commit-reply", "--payload-file", str(payload_path)])

            self.assertEqual(rc, 0)
            out = json.loads(buf.getvalue())
            self.assertTrue(out["ok"])
            self.assertEqual(out["message_id"], "msg_out_1")
            self.assertEqual(out["session_id"], "sid-human-1")

            # Verify SentMessageStore recorded kind="desk_reply"
            sent_store = bridge.SentMessageStore(sent_path, write_file=False, load_existing=True)
            self.assertTrue(sent_store.has_message_id("msg_out_1"))
            raw_sent = json.loads(sent_path.read_text(encoding="utf-8"))
            self.assertEqual(raw_sent["by_conv"]["grp_1"][-1]["kind"], "desk_reply")

            # Verify SessionStore recorded human_edited=True and updated reply_summary
            sess_store = bridge.SessionStore(sess_path, write_file=False, load_existing=True)
            latest = sess_store.get_latest_for_session("sid-human-1")
            self.assertIsNotNone(latest)
            assert latest is not None
            self.assertTrue(latest["human_edited"])
            self.assertIn("15 秒", latest["reply_summary"])

            # Verify review-queue item marked sent
            q_after = review_queue.load_review_queue(root)
            self.assertEqual(q_after["items"][0]["status"], "sent")
            self.assertIn("15 秒", q_after["items"][0]["final_reply"])

            # Verify build_prompt & ask_bot_detailed --resume inject <human_corrected_previous_reply>
            built = bridge.build_prompt(
                "那重试次数呢？",
                sender="Alice",
                human_corrected_reply=latest["reply_summary"],
            )
            self.assertIn("<human_corrected_previous_reply>", built)
            self.assertIn("15 秒", built)

            captured_cmds: list[list[str]] = []

            def fake_resume_subproc(cmd, **kwargs):
                captured_cmds.append(list(cmd))
                out_json = json.dumps({"type": "result", "result": "重试次数为 2 次", "session_id": "sid-human-2", "is_error": False})
                return subprocess.CompletedProcess(cmd, 0, stdout=out_json, stderr="")

            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "WORKSPACE_DIR", root),
                mock.patch.object(bridge, "CLAUDE_CONFIG_DIR", root / "runtime" / "claude"),
                mock.patch.object(bridge, "AUDIT_DIR", root / "runtime" / "audit"),
                mock.patch.object(bridge, "EXPORTS_DIR", root / "runtime" / "exports"),
                mock.patch.object(bridge, "SESSIONS_STATE_PATH", sess_path),
                mock.patch.object(bridge, "load_config", return_value={"bot_name": "QABot", "fast_track_enabled": False}),
                mock.patch.object(bridge.subprocess, "run", side_effect=fake_resume_subproc),
            ):
                bridge.ask_bot_detailed("那重试次数呢？", resume_session_id="sid-human-1", resume_mode="cli_resume", turn_count=2)

            self.assertEqual(len(captured_cmds), 1)
            sent_prompt_arg = captured_cmds[0][-1]
            self.assertIn("<human_corrected_previous_reply>", sent_prompt_arg)
            self.assertIn("15 秒", sent_prompt_arg)

    def test_cli_ask_json_fields_distill_kb_replay_audit_and_domain_hot_reload(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            audit_dir = root / "runtime" / "audit"
            logs_dir = root / "runtime" / "logs"
            audit_dir.mkdir(parents=True)
            logs_dir.mkdir(parents=True)

            orig_audit = {
                "audit_id": "20261217-orig01",
                "task_id": "task-orig-1",
                "question": "订单状态异常怎么排查",
                "elapsed_ms": 4200,
                "steps": [{"label": "检索代码", "detail": "a"}, {"label": "只读查库", "detail": "b"}],
                "result": "初版排障结论：在 orders-service/src/OrderDao.java 核查 status 字段",
            }
            (audit_dir / "20261217-orig01.json").write_text(json.dumps(orig_audit, ensure_ascii=False), encoding="utf-8")
            (logs_dir / "sql-20261217.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"task_id": "task-orig-1", "status": "rejected", "sql": "SELECT * FROM orders"}),
                        json.dumps({"task_id": "task-orig-1", "status": "rejected", "sql": "SELECT * FROM orders"}),
                        json.dumps({"task_id": "task-replay-1", "status": "ok", "sql": "SELECT id FROM orders WHERE id = 1"}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # 1) --ask --json-output includes elapsed_ms, permission_denials, prompt_fingerprint
            ask_buf = io.StringIO()
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=(
                        "CLI 回答",
                        audit_dir / "a2.json",
                        {
                            "audit_id": "a2",
                            "session_id": "s2",
                            "elapsed_ms": 345,
                            "permission_denials": ["Write"],
                            "prompt_fingerprint": "fp-xyz",
                        },
                    ),
                ),
                redirect_stdout(ask_buf),
            ):
                self.assertEqual(bridge.main(["--ask", "测试问题", "--json-output"]), 0)
            ask_out = json.loads(ask_buf.getvalue())
            self.assertEqual(ask_out["elapsed_ms"], 345)
            self.assertEqual(ask_out["permission_denials"], ["Write"])
            self.assertEqual(ask_out["prompt_fingerprint"], "fp-xyz")

            # 2) --replay-audit compares baseline vs replay including sql_rejects
            replay_buf = io.StringIO()
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(
                    bridge,
                    "ask_bot_detailed",
                    return_value=(
                        "重放后更快结论",
                        audit_dir / "20261217-rep01.json",
                        {
                            "audit_id": "20261217-rep01",
                            "elapsed_ms": 1100,
                            "steps": [{"label": "读取文件", "detail": "runbook"}],
                            "result": "重放后更快结论",
                        },
                    ),
                ) as m_replay_ask,
                redirect_stdout(replay_buf),
            ):
                self.assertEqual(bridge.main(["--replay-audit", "20261217-orig01", "--task-id", "task-replay-1"]), 0)
            self.assertTrue(m_replay_ask.call_args.kwargs["no_session_persistence"])
            rep_out = json.loads(replay_buf.getvalue())
            self.assertEqual(rep_out["source_audit_id"], "20261217-orig01")
            self.assertEqual(rep_out["baseline"]["sql_rejects"], 2)
            self.assertEqual(rep_out["baseline"]["step_count"], 2)
            self.assertEqual(rep_out["replay"]["replay_audit_id"], "20261217-rep01")
            self.assertEqual(rep_out["replay"]["sql_rejects"], 0)
            self.assertEqual(rep_out["replay"]["step_count"], 1)

            # 3) --distill-kb produces sanitized runbook JSON draft
            distill_buf = io.StringIO()
            with (
                mock.patch.object(bridge, "BOT_ROOT", root),
                mock.patch.object(bridge, "load_config", return_value={}),
                redirect_stdout(distill_buf),
            ):
                self.assertEqual(bridge.main(["--distill-kb", "--audit-id", "20261217-orig01"]), 0)
            distill_out = json.loads(distill_buf.getvalue())
            self.assertIn("slug", distill_out)
            self.assertIn("markdown", distill_out)
            self.assertEqual(distill_out["source_audit_id"], "20261217-orig01")

            # 4) DomainRuntimeCache mtime hot-reload picks up updated domain.json without restart
            dom_dir = root / "domain-pack"
            dom_dir.mkdir(parents=True)
            dom_json = dom_dir / "domain.json"
            dom_json.write_text(json.dumps({"scope_description": "旧业务域 V1"}, ensure_ascii=False), encoding="utf-8")
            dom_cfg = {"domain_dir": str(dom_dir)}
            cache = bridge.DomainRuntimeCache(bot_root=root, initial_cfg=dom_cfg)
            d1, _, _ = cache.get_current(dom_cfg)
            self.assertEqual(d1.scope_description, "旧业务域 V1")

            dom_json.write_text(json.dumps({"scope_description": "新热加载业务域 V2"}, ensure_ascii=False), encoding="utf-8")
            os.utime(dom_json, ns=( dom_json.stat().st_mtime_ns + 10_000_000, dom_json.stat().st_mtime_ns + 10_000_000 ))
            d2, _, _ = cache.get_current(dom_cfg)
            self.assertEqual(d2.scope_description, "新热加载业务域 V2")


if __name__ == "__main__":
    unittest.main()
