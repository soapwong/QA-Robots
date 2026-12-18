import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

if "fcntl" not in sys.modules:
    try:
        import fcntl  # noqa: F401
    except ImportError:
        sys.modules["fcntl"] = types.SimpleNamespace(
            LOCK_EX=2,
            LOCK_UN=8,
            flock=lambda *args, **kwargs: None,
        )

from bridge import bridge


class TestBridgeCliProgress(unittest.TestCase):
    def test_cli_progress_file_running_and_done(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            prog_path = Path(td) / "progress.json"
            snapshots: list[dict] = []

            def fake_ask_bot_detailed(question: str, **kwargs):
                self.assertEqual(question, "为什么超时")
                self.assertEqual(kwargs.get("task_id"), "job-42")
                on_progress = kwargs.get("on_progress")
                self.assertIsNotNone(on_progress)

                on_progress("检索知识库", "命中 2 条")
                snapshots.append(json.loads(prog_path.read_text(encoding="utf-8")))

                on_progress("调用工具", "bash: ls")
                snapshots.append(json.loads(prog_path.read_text(encoding="utf-8")))

                return ("排查结论", Path(td) / "audit.json", {"session_id": "sess-1", "audit_id": "aud-1"})

            with mock.patch.object(bridge, "ask_bot_detailed", side_effect=fake_ask_bot_detailed):
                rc = bridge.main(
                    [
                        "--ask",
                        "为什么超时",
                        "--json-output",
                        "--progress-file",
                        str(prog_path),
                        "--task-id",
                        "job-42",
                    ]
                )

            self.assertEqual(rc, 0)
            self.assertEqual(snapshots[0]["stage"], "running")
            self.assertEqual(snapshots[0]["stage_label"], "检索知识库")
            self.assertEqual(len(snapshots[0]["steps"]), 1)
            self.assertEqual(snapshots[1]["stage_label"], "调用工具")
            self.assertEqual(len(snapshots[1]["steps"]), 2)

            final_data = json.loads(prog_path.read_text(encoding="utf-8"))
            self.assertEqual(final_data["stage"], "done")
            self.assertEqual(final_data["stage_label"], "已完成")
            self.assertIsInstance(final_data["updated_at"], int)
            self.assertEqual(final_data["steps"][-1]["stage"], "done")
            self.assertEqual(final_data["steps"][-1]["label"], "已完成")

            leftover_tmps = list(Path(td).glob("progress.json.tmp-*"))
            self.assertEqual(leftover_tmps, [])

    def test_cli_progress_file_error_stage(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            prog_path = Path(td) / "progress.json"

            def failing_ask_bot_detailed(question: str, **kwargs):
                on_progress = kwargs.get("on_progress")
                if on_progress is not None:
                    on_progress("分析中", "step 1")
                raise RuntimeError("cli failed")

            with mock.patch.object(bridge, "ask_bot_detailed", side_effect=failing_ask_bot_detailed):
                with self.assertRaises(RuntimeError):
                    bridge.main(
                        [
                            "--ask",
                            "test error",
                            "--progress-file",
                            str(prog_path),
                            "--task-id",
                            "job-err",
                        ]
                    )

            final_data = json.loads(prog_path.read_text(encoding="utf-8"))
            self.assertEqual(final_data["stage"], "error")
            self.assertEqual(final_data["stage_label"], "执行失败")
            self.assertIsInstance(final_data["updated_at"], int)
            self.assertEqual(final_data["steps"][-1]["stage"], "error")
            self.assertEqual(final_data["steps"][-1]["detail"], "cli failed")


if __name__ == "__main__":
    unittest.main()
