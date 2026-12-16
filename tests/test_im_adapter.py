import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from bridge.im import (
    DingTalkDwsAdapter,
    IMAdapter,
    ReplyTarget,
    WebhookAdapter,
    create_im_adapter,
    register_im_adapter,
)
from bridge.im.dingtalk_dws import parse_recent_dws_messages


class TestIMAdapter(unittest.TestCase):
    def test_factory_builtin_and_custom_registration(self) -> None:
        dws = create_im_adapter({"im": {"adapter": "dingtalk_dws"}})
        self.assertIsInstance(dws, DingTalkDwsAdapter)

        wh = create_im_adapter({"im": {"adapter": "webhook"}})
        self.assertIsInstance(wh, WebhookAdapter)

        class DummyAdapter(IMAdapter):
            name = "dummy_custom"

            def __init__(self, cfg=None):
                self.cfg = cfg

            def build_stream_specs(self, cfg):
                return []

            def iter_events(self, spec, stop_event, *, log_fn):
                return iter([])

            def send_text(self, target, content, *, kind="reply"):
                raise NotImplementedError

        register_im_adapter("dummy_custom", DummyAdapter)
        custom = create_im_adapter({"im": {"adapter": "dummy_custom"}})
        self.assertEqual(custom.name, "dummy_custom")

    def test_dingtalk_build_stream_specs_multi_profile(self) -> None:
        cfg = {
            "im": {
                "adapter": "dingtalk_dws",
                "dws_bin": "dws",
                "default_profile": "prof_default",
                "group_profiles": {"grp_2": "prof_b"},
                "direct_user_profiles": {"usr_1": "prof_dm"},
            },
            "allowed_groups": {"grp_1": "Group 1", "grp_2": "Group 2"},
            "direct_chat_mode": "allowlist",
            "allowed_direct_users": {"usr_1": "User 1"},
        }
        adapter = DingTalkDwsAdapter(cfg)
        specs = adapter.build_stream_specs(cfg)
        cmds = [" ".join(s.command) for s in specs]
        self.assertEqual(len(specs), 3)
        self.assertTrue(any("--profile prof_default event consume user_im_message_receive_group --group grp_1" in c for c in cmds))
        self.assertTrue(any("--profile prof_b event consume user_im_message_receive_group --group grp_2" in c for c in cmds))
        self.assertTrue(any("--profile prof_dm event consume user_im_message_receive_o2o --open-dingtalk-id usr_1" in c for c in cmds))

    def test_dingtalk_send_text_and_file_mocked(self) -> None:
        cfg = {"im": {"adapter": "dingtalk_dws", "dws_bin": "/mock/dws"}}
        adapter = DingTalkDwsAdapter(cfg)
        target = ReplyTarget(
            conversation_id="conv_1",
            is_direct=False,
            sender_id="uid_1",
            ref_msg_id="msg_in_1",
            profile="prof_a",
        )
        ok_proc = subprocess.CompletedProcess([], 0, stdout=json.dumps({"openMessageId": "msg_out_1"}), stderr="")
        with mock.patch("bridge.im.dingtalk_dws.subprocess.run", return_value=ok_proc) as m_run:
            res = adapter.send_text(target, "排查结论如下")
            self.assertEqual(res.message_id, "msg_out_1")
            called_cmd = m_run.call_args[0][0]
            self.assertEqual(called_cmd[:3], ["/mock/dws", "--profile", "prof_a"])
            self.assertIn("--ref-msg-id", called_cmd)

        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "report.xlsx"
            fp.write_bytes(b"xlsx")
            with mock.patch("bridge.im.dingtalk_dws.subprocess.run", return_value=ok_proc) as m_run:
                f_res = adapter.send_file(target, fp)
                self.assertEqual(f_res.message_id, "msg_out_1")
                self.assertIn("--msg-type", m_run.call_args[0][0])

    def test_parse_recent_dws_messages_roles_and_order(self) -> None:
        raw = [
            {"messageId": "m4", "sender": "Alice", "senderId": "u_alice", "createTime": "12:03:00", "text": "当前问题"},
            {"messageId": "m3", "sender": "Owner", "senderId": "u_owner", "createTime": "12:02:00", "text": "真人接管回复"},
            {"messageId": "m2", "sender": "Owner", "senderId": "u_owner", "createTime": "12:01:00", "text": "工具代发", "messageAiSendFlag": "1"},
            {"messageId": "m1", "sender": "Alice", "senderId": "u_alice", "createTime": "12:00:00", "text": "前置背景"},
        ]
        msgs = parse_recent_dws_messages(
            raw,
            exclude_msg_ids={"m4"},
            is_direct=True,
            peer_sender_ids={"u_alice"},
            peer_sender_name="Alice",
            limit=10,
            now=1700000000.0,
        )
        self.assertEqual([m.message_id for m in msgs], ["m1", "m2", "m3"])
        self.assertEqual([m.role for m in msgs], ["peer", "owner_tool", "owner_human"])

    def test_webhook_payload_parse(self) -> None:
        ev = WebhookAdapter.parse_payload({
            "event_id": "e1",
            "message_id": "m1",
            "chat_id": "c1",
            "is_direct": True,
            "sender_id": "s1",
            "sender_name": "Bob",
            "text": "hello",
        })
        self.assertEqual(ev.conversation_id, "c1")
        self.assertTrue(ev.is_direct)
        self.assertEqual(ev.content, "hello")


if __name__ == "__main__":
    unittest.main()
